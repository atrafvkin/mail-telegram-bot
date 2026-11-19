import asyncio
import copy
from datetime import timedelta

import pytest
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError
from aiogram.methods import DeleteMessage
from conftest import ROOT, job, legacy_plan, live, save_mail
from sqlalchemy import func, select
from test_end_to_end import drain
from test_presentation import install, response
from test_rich_cards import click, event_for
from test_workflows import drain_delivery

from mail_telegram_bot.db import (
    Action,
    Callback,
    CleanupTarget,
    Event,
    Job,
    Message,
    Part,
    Resolution,
    SenderRule,
    Setting,
    now,
    uid,
)
from mail_telegram_bot.mime import parse_eml
from mail_telegram_bot.runtime import Runtime, persist_updates
from mail_telegram_bot.service import Service
from mail_telegram_bot.triage import REVIEW_RESULT, sent_part
from mail_telegram_bot.ui import UI


async def resolve(service, mid, kind="KEEP"):
    async with service.db.sessions() as s:
        revision = (await s.get(Message, mid)).revision
    task = job("action", mid, revision=revision)
    task.payload["kind"] = kind
    assert await service.action(task)
    async with service.db.sessions() as s:
        return await s.scalar(select(Resolution).where(Resolution.key == task.key))


async def cleanup(service, resolution):
    task = job("cleanup", resolution.message_id, resolution_id=resolution.id)
    for _ in range(30):
        if await service.triage.cleanup(task):
            return
    pytest.fail("cleanup did not finish")


@pytest.mark.parametrize("variant", ["gpt", "fallback", "long", "legacy"])
async def test_five_buttons_and_all_parts_cleaned_in_each_format(service, ordinary, variant):
    mail = parse_eml((ROOT / "tests/fixtures/attachments.eml").read_bytes(), received_ms=2000)
    if variant == "long":
        mail.text = "complete original body\n" * 3000
    if variant == "gpt":
        client = install(service, response(mail.text))
    mid = await save_mail(service, mail)
    await (legacy_plan(service, mid) if variant == "legacy" else service.delivery.plan(mid))
    await drain_delivery(service, mid)
    for card in (x for x in service.telegram.sent if x.get("rows")):
        assert [[b[0].lower() for b in row] for row in card["rows"]] == [
            ["оставить", "архив", "удалить"],
            ["всегда архивировать", "всегда удалять"],
        ]
    other = copy.deepcopy(ordinary)
    other.provider_id = "unrelated"
    other_mid = await save_mail(service, other)
    await service.delivery.plan(other_mid)
    await drain_delivery(service, other_mid)
    async with service.db.sessions() as s:
        ids = set(await s.scalars(select(Part.telegram_id).where(Part.message_id == mid)))
    resolution = await resolve(service, mid)
    await cleanup(service, resolution)
    assert set(service.telegram.deleted) == ids
    assert not service.provider.mutations
    if variant == "gpt":
        # The unrelated mail uses the fallback after exhausting the stub response.
        assert len(client.calls) >= 1


async def test_review_restart_sync_and_live_switch_never_replay_choice(service, ordinary):
    mid = await save_mail(service, ordinary)
    await service.delivery.plan(mid)
    await drain_delivery(service, mid)
    before = copy.deepcopy(service.provider.messages)
    resolution = await resolve(service, mid, "TRASH")
    restarted = Service(service.db, service.provider, service.telegram, service.engine, service.config)
    await cleanup(restarted, resolution)
    await live(service.db)
    await restarted.fetch(job("fetch", mid))
    await restarted.process(job("process", mid))
    await restarted.delivery.plan(mid, force=True)
    task = job("action", mid, automatic=True)
    task.payload["kind"] = "TRASH"
    await restarted.action(task)
    assert service.provider.messages == before and not service.provider.mutations
    assert len(service.telegram.sent) == 1
    async with service.db.sessions() as s:
        m = await s.get(Message, mid)
        assert m.triage_state == "closed" and not m.resolved
        assert resolution.mode == resolution.mail_state == "review"
        assert REVIEW_RESULT in resolution.result


async def test_failed_main_action_keeps_card_and_retry_same_intent(service, ordinary, monkeypatch):
    await live(service.db)
    mid = await save_mail(service, ordinary)
    await service.delivery.plan(mid)
    await drain(Runtime(service))
    original = service.provider.state

    async def unavailable(*args):
        raise ConnectionError("fixture")

    monkeypatch.setattr(service.provider, "state", unavailable)
    await click(service, "ALWAYS_ARCHIVE", 1400, mid)
    await click(service, "set_rule", 1401)
    async with service.db.sessions() as s:
        r = await s.scalar(select(Resolution))
        assert r.state == "processing" and r.closed_at is None
        rule = await s.scalar(select(SenderRule))
        version = rule.version
        assert not list(await s.scalars(select(CleanupTarget)))
    assert not service.telegram.deleted
    assert any("карточка сохранена" in x.get("text", "") for x in service.telegram.sent)
    from mail_telegram_bot.display import rich_plain

    assert any(
        card == 1 and "правило уже сохранено" in rich_plain(blocks).lower()
        for card, blocks, _ in service.telegram.edits
    )
    monkeypatch.setattr(service.provider, "state", original)
    await UI(service).command(job("command", command="retry"))
    await drain(Runtime(service))
    assert service.telegram.deleted == [1] and len(service.provider.mutations) == 1
    async with service.db.sessions() as s:
        assert (await s.scalar(select(SenderRule))).version == version
        assert await s.scalar(select(func.count(Resolution.id))) == 1


async def test_uncertain_gmail_result_reconciles_before_cleanup(service, ordinary):
    await live(service.db)
    mid = await save_mail(service, ordinary)
    await service.delivery.plan(mid)
    await drain_delivery(service, mid)
    service.provider.crash_after_mutation = True
    task = job("action", mid, revision=0)
    task.payload["kind"] = "ARCHIVE"
    with pytest.raises(ConnectionError):
        await service.action(task)
    assert not service.telegram.deleted
    assert await service.action(task)
    assert len(service.provider.mutations) == 1
    async with service.db.sessions() as s:
        r = await s.scalar(select(Resolution))
    await cleanup(service, r)
    assert service.telegram.deleted == [1]


@pytest.mark.parametrize(
    "error,expected",
    [
        ("message to delete not found", "absent"),
        ("message can't be deleted", "retained_forbidden"),
        ("forbidden", "retained_forbidden"),
        ("invalid unrelated request", "pending"),
    ],
)
async def test_delete_errors_are_not_all_treated_as_success(service, ordinary, monkeypatch, error, expected):
    mid = await save_mail(service, ordinary)
    await service.delivery.plan(mid)
    await drain_delivery(service, mid)
    r = await resolve(service, mid)

    async def fail(*args):
        cls = TelegramForbiddenError if error == "forbidden" else TelegramBadRequest
        raise cls(method=DeleteMessage(chat_id=123456, message_id=1), message=error)

    monkeypatch.setattr(service.telegram, "delete", fail)
    if expected == "pending":
        with pytest.raises(TelegramBadRequest):
            await cleanup(service, r)
    else:
        await cleanup(service, r)
    async with service.db.sessions() as s:
        target = await s.scalar(select(CleanupTarget))
        assert target.state == expected
    if expected.startswith("retained"):
        assert "✓ Разобрано" in service.telegram.marked[0][2]
        assert REVIEW_RESULT in service.telegram.marked[0][2]


async def test_age_is_telegram_date_and_stale_files_are_compacted(service):
    mail = parse_eml((ROOT / "tests/fixtures/attachments.eml").read_bytes(), received_ms=1)
    mid = await save_mail(service, mail)
    await legacy_plan(service, mid)
    await drain_delivery(service, mid)
    async with service.db.sessions.begin() as s:
        parts = list(await s.scalars(select(Part).order_by(Part.position)))
        for p in parts:
            p.telegram_date = now() - timedelta(hours=49 if p.position < 2 else 1)
    r = await resolve(service, mid)
    await cleanup(service, r)
    assert {x[0] for x in service.telegram.marked} == {1, 2}
    assert set(service.telegram.deleted) == set(range(3, len(parts) + 1))
    async with service.db.sessions() as s:
        assert (
            len(list(await s.scalars(select(CleanupTarget).where(CleanupTarget.state == "retained_age"))))
            == 2
        )


async def test_close_during_upload_captures_late_id_and_stops_next_parts(service, monkeypatch):
    mail = parse_eml((ROOT / "tests/fixtures/attachments.eml").read_bytes(), received_ms=2000)
    mid = await save_mail(service, mail)
    await legacy_plan(service, mid)
    await service.delivery.part(mid)
    entered, release = asyncio.Event(), asyncio.Event()
    original = service.telegram.document

    async def delayed(*args, **kwargs):
        entered.set()
        await release.wait()
        return await original(*args, **kwargs)

    monkeypatch.setattr(service.telegram, "document", delayed)
    sending = asyncio.create_task(service.delivery.part(mid))
    await asyncio.wait_for(entered.wait(), 5)
    r = await resolve(service, mid)
    assert not await service.triage.cleanup(job("cleanup", mid, resolution_id=r.id))
    release.set()
    await sending
    await service.delivery.part(mid)
    await cleanup(service, r)
    assert service.telegram.deleted == [2, 1]
    assert len(service.telegram.sent) == 2
    async with service.db.sessions() as s:
        m = await s.get(Message, mid)
        assert m.delivery != "complete" and m.triage_state == "closed"
        assert list(await s.scalars(select(Part).where(Part.state == "pending")))


async def test_concurrent_choices_have_one_resolution(service, ordinary):
    mid = await save_mail(service, ordinary)
    await service.delivery.plan(mid)
    await drain_delivery(service, mid)
    first, second = job("action", mid, revision=0), job("action", mid, revision=0)
    first.payload["kind"], second.payload["kind"] = "KEEP", "TRASH"
    await asyncio.gather(service.action(first), service.action(second))
    await service.action(second)
    async with service.db.sessions() as s:
        assert await s.scalar(select(func.count(Resolution.id))) == 1
        assert await s.scalar(select(func.count(Action.id))) == 1


async def test_undo_from_menu_restores_once_with_cache_and_protects_new_card(service):
    mail = parse_eml((ROOT / "tests/fixtures/attachments.eml").read_bytes(), received_ms=2000)
    client = install(service, response(mail.text))
    mid = await save_mail(service, mail)
    await service.delivery.plan(mid)
    await drain(Runtime(service))
    old_card = copy.deepcopy(service.telegram.sent[0])
    async with service.db.sessions() as s:
        old_cb = await s.scalar(
            select(Callback).where(Callback.command == "TRASH", Callback.message_id == mid)
        )
    await click(service, "KEEP", 1500, mid)
    await UI(service).command(job("command", command="actions"))
    await drain(Runtime(service))
    await click(service, "undo_triage", 1501)
    async with service.db.sessions() as s:
        m = await s.get(Message, mid)
        r = await s.scalar(select(Resolution))
        assert m.triage_state == "open" and m.generation == 1 and m.card_id != 1
        new_card_id = m.card_id
    restored = service.telegram.sent[new_card_id - 1]
    assert restored["documents"] == old_card["documents"]
    assert len(client.calls) == 1 and not service.provider.mutations
    await persist_updates(service.db, [event_for(old_cb.id, 1502, 1)], service.config, 777)
    await drain(Runtime(service))
    await cleanup(service, r)
    await service.triage.undo(job("undo_triage", resolution_id=r.id))
    await drain(Runtime(service))
    assert new_card_id not in service.telegram.deleted
    assert len([x for x in service.telegram.sent if x.get("blocks")]) == 2
    assert len(client.calls) == 1


async def test_restart_after_mail_undo_commit_still_restores_once(service, ordinary):
    await live(service.db)
    mid = await save_mail(service, ordinary)
    await service.delivery.plan(mid)
    await drain_delivery(service, mid)
    r = await resolve(service, mid, "ARCHIVE")
    assert await service.actions.undo(r.action_id) == "отменено"
    mutations = len(service.provider.mutations)
    await service.triage.undo(job("undo_triage", resolution_id=r.id))
    await drain(Runtime(service))
    assert len(service.provider.mutations) == mutations
    async with service.db.sessions() as s:
        assert (await s.get(Message, mid)).generation == 1
        assert (await s.get(Resolution, r.id)).state == "undone"


async def test_late_part_reopens_finished_cleanup_job(service, ordinary):
    mid = await save_mail(service, ordinary)
    await service.delivery.plan(mid)
    await drain_delivery(service, mid)
    await resolve(service, mid)
    await drain(Runtime(service))
    async with service.db.sessions.begin() as s:
        m = await s.get(Message, mid)
        p = Part(
            id=uid(),
            message_id=mid,
            generation=0,
            kind="attachment",
            part_key="late",
            content_cipher=service.db.encrypt({}),
            position=1,
            state="sent",
        )
        s.add(p)
        await sent_part(s, m, p, 100, service.config.owner_chat_id)
    await drain(Runtime(service))
    assert set(service.telegram.deleted) == {1, 100}


async def test_backfill_requires_owner_action_and_exact_link(service, ordinary):
    mid = await save_mail(service, ordinary)
    await service.delivery.plan(mid)
    await drain_delivery(service, mid)
    async with service.db.sessions.begin() as s:
        setting = await s.get(Setting, 1)
        setting.value = {**setting.value, "verified_bot": 777}
        command_id = uid()
        s.add(Event(id=1800, cipher=service.db.encrypt({**event_for("legacy", 1800), "_bot_id": 777})))
        s.add(
            Job(
                id=command_id,
                key="command:1800",
                lane="ui",
                kind="command",
                state="done",
                payload={"revision": 0},
            )
        )
    await service.actions.perform(mid, "KEEP", "manual:" + command_id)
    other = copy.deepcopy(ordinary)
    other.provider_id = "read-not-resolved"
    other.labels = ["INBOX"]
    other_mid = await save_mail(service, other)
    await service.delivery.plan(other_mid)
    await drain_delivery(service, other_mid)
    await service.triage.migrate_history()
    await drain(Runtime(service))
    async with service.db.sessions() as s:
        assert (await s.get(Message, mid)).triage_state == "closed"
        assert (await s.get(Message, other_mid)).triage_state == "open"
        assert await s.scalar(select(func.count(Resolution.id))) == 1
    assert service.telegram.deleted == [1]
    await service.triage.migrate_history()
    assert service.telegram.deleted == [1]


async def test_rule_save_failure_does_not_close_or_delete_card(service, ordinary, monkeypatch):
    import mail_telegram_bot.triage as module

    mid = await save_mail(service, ordinary)
    await service.delivery.plan(mid)
    await drain(Runtime(service))
    original = module.lock_sender

    async def unavailable(*args):
        raise ConnectionError("rule database unavailable")

    monkeypatch.setattr(module, "lock_sender", unavailable)
    await click(service, "ALWAYS_TRASH", 1900, mid)
    await click(service, "set_rule", 1901)
    async with service.db.sessions() as s:
        assert (await s.get(Message, mid)).triage_state == "open"
        assert not await s.scalar(select(SenderRule))
        assert not await s.scalar(select(CleanupTarget))
    assert not service.telegram.deleted and not service.provider.mutations
    monkeypatch.setattr(module, "lock_sender", original)
    await UI(service).command(job("command", command="retry"))
    await drain(Runtime(service))
    assert service.telegram.deleted == [1]


@pytest.mark.parametrize("changed", [False, True])
async def test_rule_undo_preserves_later_sender_change(service, ordinary, changed):
    mid = await save_mail(service, ordinary)
    await service.delivery.plan(mid)
    await drain_delivery(service, mid)
    r = await resolve(service, mid, "ALWAYS_ARCHIVE")
    if changed:
        await service.actions.set_sender(ordinary.sender, "SHOW")
    await service.triage.undo(job("undo_triage", resolution_id=r.id))
    await drain(Runtime(service))
    async with service.db.sessions() as s:
        rule = await s.scalar(select(SenderRule))
        assert rule.enabled == changed
        assert rule.action == ("SHOW" if changed else "ARCHIVE")
    assert not service.provider.mutations


async def test_history_pagination_keeps_fourth_and_later_actions_reachable(service, ordinary):
    for index in range(5):
        mail = copy.deepcopy(ordinary)
        mail.provider_id = f"page-{index}"
        mid = await save_mail(service, mail)
        await resolve(service, mid)
    await drain(Runtime(service))
    await UI(service).command(job("command", command="actions"))
    await drain(Runtime(service))
    rows = service.telegram.sent[-1]["rows"]
    assert sum(label.startswith("Отменить:") for row in rows for label, _ in row) == 4
    assert any(label == "дальше" for row in rows for label, _ in row)
    await UI(service).command(job("command", command="actions", offset=4))
    await drain(Runtime(service))
    rows = service.telegram.sent[-1]["rows"]
    assert sum(label.startswith("Отменить:") for row in rows for label, _ in row) == 1
    assert any(label == "предыдущие" for row in rows for label, _ in row)
