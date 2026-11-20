import copy
from datetime import UTC, datetime
from types import SimpleNamespace

from conftest import job, save_mail
from sqlalchemy import select
from test_triage import resolve

from mail_telegram_bot.check_summary import body, kept_inbox
from mail_telegram_bot.db import CheckReport, Job, Message, Run, uid
from mail_telegram_bot.provider import ProviderError
from mail_telegram_bot.runtime import Runtime
from mail_telegram_bot.updates import envelope


async def count(service):
    async with service.db.sessions() as s:
        return await kept_inbox(s, service.provider)


async def test_current_keep_counts_read_unread_and_external_archive_and_undo(service, ordinary):
    mid = await save_mail(service, ordinary)
    assert await count(service) == 0
    resolution = await resolve(service, mid)
    assert await count(service) == 1
    service.provider.messages[ordinary.provider_id].labels = ["INBOX"]
    assert await count(service) == 1
    service.provider.messages[ordinary.provider_id].labels = ["UNREAD", "STARRED"]
    assert await count(service) == 0
    service.provider.messages[ordinary.provider_id].labels = ["INBOX", "UNREAD"]
    assert await count(service) == 1
    await service.triage.undo(job("undo_triage", mid, resolution_id=resolution.id))
    assert await count(service) == 0
    await resolve(service, mid, "ARCHIVE")
    assert await count(service) == 0  # review leaves INBOX, but the latest choice is no longer KEEP


async def test_unavailable_is_not_stale_or_zero_and_missing_is_absent(service, ordinary, monkeypatch):
    await resolve(service, await save_mail(service, ordinary))

    async def unavailable(mid):
        raise ProviderError(503, "synthetic")

    monkeypatch.setattr(service.provider, "state", unavailable)
    assert await count(service) is None
    assert "счётчик недоступен" in body([], [], None)

    async def missing(mid):
        raise ProviderError(404, "synthetic")

    monkeypatch.setattr(service.provider, "state", missing)
    assert await count(service) == 0


async def test_concurrent_owner_change_invalidates_total(service, ordinary, monkeypatch):
    mid = await save_mail(service, ordinary)
    await resolve(service, mid)
    original = service.provider.state

    async def changed(provider_id):
        async with service.db.sessions.begin() as s:
            (await s.get(Message, mid)).resolution_id = None
        return await original(provider_id)

    monkeypatch.setattr(service.provider, "state", changed)
    assert await count(service) is None


async def test_run_counts_exclude_old_queue_and_failed_partial_and_repeated_completion(service, ordinary):
    old = await save_mail(service, ordinary)
    new_mail = copy.deepcopy(ordinary)
    new_mail.provider_id = "new"
    fresh = await save_mail(service, new_mail)
    async with service.db.sessions.begin() as s:
        run = Run(id=uid(), state="processing")
        s.add(run)
        await s.flush()
        (await s.get(Message, old)).delivery = "complete"
        message = await s.get(Message, fresh)
        message.run_id, message.delivery = run.id, "partial"
        s.add(
            Job(
                id=uid(),
                key=uid(),
                lane="delivery",
                kind="parts",
                state="failed",
                run_id=run.id,
                payload={"message_id": fresh},
            )
        )
        s.add(
            Job(
                id=uid(),
                key=uid(),
                lane="delivery",
                kind="parts",
                state="done",
                run_id=run.id,
                payload={"message_id": old},
            )
        )
    runtime = Runtime(service)
    await runtime.summaries()
    await runtime.summaries()
    async with service.db.sessions() as s:
        reports = list(await s.scalars(select(CheckReport)))
    assert len(reports) == 1
    assert "получено новых писем: 1" in reports[0].body
    assert "обработано: 0 из 1" in reports[0].body
    assert "есть незавершённая обработка" in reports[0].body


def test_moscow_date_and_new_report_reply_envelope():
    value = body([], [], 4, datetime(2026, 11, 20, 21, 30, tzinfo=UTC))
    assert value.splitlines() == [
        "почта проверена · 21 ноября, 00:30 мск",
        "получено новых писем: 0",
        "обработано: 0 из 0",
        "оставлено во «входящих»: 4",
    ]
    update = {"update_id": 1, "message": {"text": "/report known", "reply_to_message": {"text": value}}}
    assert envelope(update)["message"]["report_reply"]["text"] == value


def test_delivered_parse_warning_is_not_unfinished_processing():
    message = SimpleNamespace(id="one", delivery="complete", processing="review", problem="quoted text")
    assert "обработано: 1 из 1" in body([message], [], 0)
    assert "незавершённая" not in body([message], [], 0)
