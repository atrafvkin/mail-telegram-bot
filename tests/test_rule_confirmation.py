import copy

import pytest
from conftest import job, legacy_plan, live, save_mail
from sqlalchemy import func, select
from test_end_to_end import drain
from test_rich_cards import click, event_for
from test_workflows import drain_delivery

from mail_telegram_bot.db import Callback, Message, SenderRule
from mail_telegram_bot.display import rich_plain
from mail_telegram_bot.runtime import Runtime, persist_updates
from mail_telegram_bot.service import Service
from mail_telegram_bot.ui import UI


@pytest.mark.parametrize("mode", ["review", "live"])
@pytest.mark.parametrize("action", ["ARCHIVE", "TRASH"])
async def test_rule_real_event_shape_next_incoming_restart_and_opposite(service, ordinary, mode, action):
    if mode == "live":
        await live(service.db)
    mid = await save_mail(service, ordinary)
    await service.delivery.plan(mid)
    await drain(Runtime(service))
    await UI(service).command(job("command", command="menu"))
    await drain(Runtime(service))
    old_menu = len(service.telegram.sent)
    token = await click(service, "ALWAYS_" + action, 3000, mid)
    # It must edit the mail itself even if a persistent menu exists elsewhere.
    assert len(service.telegram.sent) == old_menu
    assert service.telegram.edits[-1][0] == 1
    assert "правило пока не сохранено" in rich_plain(service.telegram.edits[-1][1])
    assert len([b for row in service.telegram.edits[-1][2] for b in row]) == 7
    await click(service, "set_rule", 3001, mid)
    async with service.db.sessions() as s:
        r = await s.scalar(select(SenderRule))
        assert r.sender == ordinary.sender and r.action == action and r.enabled
        version = r.version
        assert (await s.get(Message, mid)).triage_state == "closed"
    await persist_updates(service.db, [event_for(token, 3002)], service.config, 777)
    await drain(Runtime(service))
    async with service.db.sessions() as s:
        assert await s.scalar(select(func.count(SenderRule.id))) == 1
        assert (await s.scalar(select(SenderRule))).version == version
    restarted = Service(service.db, service.provider, service.telegram, service.engine, service.config)
    next_mail = copy.deepcopy(ordinary)
    next_mail.provider_id, next_mail.subject = "next-incoming", "Код подтверждения 482761"
    next_mail.labels = ["INBOX", "UNREAD"]
    service.provider.add(next_mail)
    other = copy.deepcopy(next_mail)
    other.provider_id, other.sender = "other-incoming", "another@sender.example"
    service.provider.add(other)
    await restarted.sync.request()
    await drain(Runtime(restarted))
    async with service.db.sessions() as s:
        row = await s.scalar(select(Message).where(Message.provider_id == "next-incoming"))
        unrelated = await s.scalar(select(Message).where(Message.provider_id == "other-incoming"))
        assert row.decision["rule_id"] == "sender" and row.decision["action"] == action
        assert unrelated.decision["rule_id"] != "sender" and unrelated.delivery == "complete"
        assert unrelated.triage_state == "open"
        assert row.delivery == ("complete" if mode == "review" else "not_required")
    if mode == "review":
        assert not service.provider.mutations
        assert service.provider.messages["next-incoming"].labels == ["INBOX", "UNREAD"]
    else:
        assert [m[0] for m in service.provider.mutations] == ["m1", "next-incoming"]
    # Opposite choice uses a fresh explicit card; it replaces the same unique rule.
    replacement = copy.deepcopy(ordinary)
    replacement.provider_id = "opposite-control"
    replacement_mid = await save_mail(restarted, replacement)
    await restarted.delivery.plan(replacement_mid, force=True)
    await drain(Runtime(restarted))
    if mode == "review":
        assert any(
            "сохранённое правило точного отправителя" in rich_plain(blocks)
            for _, blocks, _ in service.telegram.edits
        )
    opposite = "TRASH" if action == "ARCHIVE" else "ARCHIVE"
    await click(restarted, "ALWAYS_" + opposite, 3003, replacement_mid)
    await click(restarted, "set_rule", 3004, replacement_mid)
    async with service.db.sessions() as s:
        assert await s.scalar(select(func.count(SenderRule.id))) == 1
        assert (await s.scalar(select(SenderRule))).action == opposite


@pytest.mark.parametrize("legacy", [False, True])
async def test_repeated_open_cancel_and_old_confirmation_cannot_apply_rule(service, ordinary, legacy):
    mid = await save_mail(service, ordinary)
    await (legacy_plan(service, mid) if legacy else service.delivery.plan(mid))
    await drain_delivery(service, mid)
    token = await click(service, "ALWAYS_TRASH", 3100, mid)
    async with service.db.sessions() as s:
        confirmation = await s.scalar(
            select(Callback).where(Callback.command == "set_rule").order_by(Callback.created.desc())
        )
    # Repeating the initial button is harmless and presents fresh confirmation on the same card.
    await persist_updates(service.db, [event_for(token, 3101)], service.config, 777)
    await drain(Runtime(service))
    await persist_updates(service.db, [event_for(confirmation.id, 3102)], service.config, 777)
    await drain(Runtime(service))
    async with service.db.sessions() as s:
        assert not await s.scalar(select(SenderRule))
        assert (await s.get(Message, mid)).triage_state == "open"
    await click(service, "cancel_rule", 3103, mid)
    async with service.db.sessions() as s:
        assert not (await s.get(Message, mid)).pending_rule
    assert not service.provider.mutations and not service.telegram.deleted
