import asyncio
from datetime import timedelta

import pytest
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError
from aiogram.methods import DeleteMessage, SendMessage
from conftest import job, save_mail
from sqlalchemy import select, update
from test_end_to_end import drain
from test_workflows import drain_delivery

from mail_telegram_bot.db import CheckReport, Event, Job, Run, Setting, now, uid
from mail_telegram_bot.reports import Reports
from mail_telegram_bot.runtime import Runtime
from mail_telegram_bot.updates import envelope


async def prepared(service, created=None):
    async with service.db.sessions.begin() as s:
        run = Run(id=uid(), created=created or now(), state="complete")
        s.add(run)
        await s.flush()
        await service.reports.prepare(s, run, "новых писем нет")
    task = job("check_report")
    task.key, task.run_id = "summary:" + run.id, run.id
    return task


async def reports(service):
    async with service.db.sessions() as s:
        return list(await s.scalars(select(CheckReport).order_by(CheckReport.run_created)))


async def clean(service):
    for report in await reports(service):
        await service.reports.cleanup(job("report_cleanup", report_id=report.id))


async def test_sequential_reports_restart_and_same_run_keep_cards_menu_files(service, ordinary):
    mid = await save_mail(service, ordinary)
    await service.delivery.plan(mid)
    await drain_delivery(service, mid)
    menu = await service.telegram.text("menu")
    tasks = []
    for _ in range(3):
        task = await prepared(service)
        tasks.append(task)
        assert await service.reports.send(task)
        await clean(service)
    before = len(service.telegram.sent)
    fresh = Reports(service)
    await fresh.recover()
    await fresh.send(tasks[-1])
    await fresh.send(tasks[0])
    await clean(service)
    rows = await reports(service)
    assert len(service.telegram.sent) == before
    assert [r.delete_state for r in rows] == ["deleted", "deleted", "none"]
    assert sum(r.is_current for r in rows) == 1 and rows[-1].is_current
    assert set(service.telegram.deleted) == {r.telegram_id for r in rows[:-1]}
    assert menu not in service.telegram.deleted and 1 not in service.telegram.deleted
    assert not service.provider.mutations


async def test_concurrent_sends_and_late_old_run_never_replace_newer(service):
    old = await prepared(service, now() - timedelta(minutes=5))
    new = await prepared(service)
    await asyncio.gather(*(service.reports.send(new) for _ in range(3)))
    await service.reports.send(old)
    rows = await reports(service)
    assert rows[0].state == "superseded" and rows[1].is_current
    assert len(service.telegram.sent) == 1
    await clean(service)
    assert not service.telegram.deleted


async def test_definite_send_rejection_keeps_previous_then_retries(service, monkeypatch):
    await service.reports.send(await prepared(service))
    old = (await reports(service))[0]
    task = await prepared(service)
    original = service.telegram.text

    async def rejected(*args, **kwargs):
        raise TelegramBadRequest(method=SendMessage(chat_id=123456, text="test"), message="invalid")

    monkeypatch.setattr(service.telegram, "text", rejected)
    with pytest.raises(TelegramBadRequest):
        await service.reports.send(task)
    assert (await reports(service))[0].is_current and not service.telegram.deleted
    monkeypatch.setattr(service.telegram, "text", original)
    await service.reports.send(task)
    await clean(service)
    assert service.telegram.deleted == [old.telegram_id]


async def test_ambiguous_send_stops_and_verified_late_reconciliation_preserves_current(service, monkeypatch):
    await service.reports.send(await prepared(service))
    task = await prepared(service)
    original = service.telegram.text

    async def uncertain(*args, **kwargs):
        await original(*args, **kwargs)
        raise TimeoutError()

    monkeypatch.setattr(service.telegram, "text", uncertain)
    await service.reports.send(task)
    await service.reports.send(task)
    rows = await reports(service)
    assert rows[0].is_current and rows[1].state == "uncertain"
    assert len(service.telegram.sent) == 2 and not service.telegram.deleted
    monkeypatch.setattr(service.telegram, "text", original)
    await service.reports.send(await prepared(service))
    observed = {"chat_id": 123456, "from_id": 777, "message_id": 2, "date": now(), "text": rows[1].body}
    with pytest.raises(ValueError):
        await service.reports.reconcile(rows[1].id, {**observed, "chat_id": 999}, 777)
    await service.reports.reconcile(rows[1].id, observed, 777)
    await clean(service)
    assert set(service.telegram.deleted) == {1, 2} and (await reports(service))[-1].is_current


async def test_delete_timeout_retries_only_cleanup_at_night_even_paused(service, monkeypatch):
    await service.reports.send(await prepared(service))
    await service.reports.send(await prepared(service))
    original = service.telegram.delete
    calls = 0

    async def flaky(mid):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ConnectionError()
        await original(mid)

    monkeypatch.setattr(service.telegram, "delete", flaky)
    runtime = Runtime(service)
    async with service.db.sessions.begin() as s:
        await s.execute(update(Job).where(Job.kind == "check_report").values(state="done"))
        row = await s.get(Setting, 1)
        row.value = {**row.value, "paused": True}
    await drain(runtime)
    assert calls == 2 and len(service.telegram.sent) == 2
    assert not service.provider.requests and not service.provider.mutations
    assert (await reports(service))[0].delete_state == "deleted"


@pytest.mark.parametrize(
    "variant,expected", [("age", "retained_age"), ("forbidden", "retained_forbidden"), ("absent", "absent")]
)
async def test_permanent_and_absent_cleanup(service, monkeypatch, variant, expected):
    await service.reports.send(await prepared(service))
    old = (await reports(service))[0]
    if variant == "age":
        async with service.db.sessions.begin() as s:
            (await s.get(CheckReport, old.id)).sent_at = now() - timedelta(hours=48)
    else:

        async def failure(mid):
            exc = TelegramForbiddenError if variant == "forbidden" else TelegramBadRequest
            raise exc(
                method=DeleteMessage(chat_id=123456, message_id=mid), message="message to delete not found"
            )

        monkeypatch.setattr(service.telegram, "delete", failure)
    await service.reports.send(await prepared(service))
    await clean(service)
    await clean(service)
    row = (await reports(service))[0]
    assert row.delete_state == expected and row.delete_attempts == (0 if variant == "age" else 1)


async def test_repeated_summaries_preserve_history_without_second_report(service):
    runtime = Runtime(service)
    run_id = await service.sync.request()
    await drain(runtime)
    async with service.db.sessions.begin() as s:
        (await s.get(Run, run_id)).state = "processing"
    await drain(Runtime(service))
    assert len(await reports(service)) == len(service.telegram.sent) == 1


async def test_restart_between_send_and_commit_is_uncertain(service):
    task = await prepared(service)
    row = (await reports(service))[0]
    async with service.db.sessions.begin() as s:
        (await s.get(CheckReport, row.id)).state = "sending"
    await Reports(service).recover()
    await service.reports.send(task)
    assert not service.telegram.sent and (await reports(service))[0].state == "uncertain"


async def test_owner_reply_adopts_only_exact_legacy_report_and_preserves_newer(service):
    sent_at = now() - timedelta(hours=1)
    async with service.db.sessions.begin() as s:
        run = Run(id=uid(), created=sent_at - timedelta(seconds=5), state="complete")
        s.add(run)
        await s.flush()
        s.add(
            Job(
                id=uid(),
                key="summary:" + run.id + ":legacy",
                lane="notice",
                kind="notice",
                run_id=run.id,
                state="done",
                available=sent_at + timedelta(seconds=2),
                payload={"text": "новых писем нет"},
            )
        )
    task = await prepared(service)
    await service.reports.send(task)
    update = {
        "update_id": 700,
        "message": {
            "message_id": 90,
            "from": {"id": 123456},
            "chat": {"id": 123456, "type": "private"},
            "text": "/check",
            "reply_to_message": {
                "message_id": 50,
                "from": {"id": 777},
                "chat": {"id": 123456, "type": "private"},
                "date": int(sent_at.timestamp()),
                "text": "новых писем нет",
                "document": {"secret": "never persist"},
            },
        },
    }
    value = envelope(update)
    assert "document" not in value["message"]["report_reply"]
    async with service.db.sessions.begin() as s:
        s.add(Event(id=700, cipher=service.db.encrypt({**value, "_bot_id": 777})))
    await service.reports.observe(job("report_observe", event_id=700))
    await service.reports.observe(job("report_observe", event_id=700))
    await clean(service)
    rows = await reports(service)
    assert len(rows) == 2 and rows[-1].is_current and rows[0].delete_state == "deleted"
    assert service.telegram.deleted == [50]
    update["message"]["reply_to_message"]["text"] = "private email text"
    assert "report_reply" not in envelope(update)["message"]
