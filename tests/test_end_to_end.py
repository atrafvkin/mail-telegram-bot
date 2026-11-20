import copy
from datetime import timedelta

import pytest
from conftest import ROOT, job, live, save_mail
from sqlalchemy import func, select, update

from mail_telegram_bot.db import Account, Bulk, BulkItem, Event, Job, Message, Part, Setting, now
from mail_telegram_bot.mime import parse_eml
from mail_telegram_bot.runtime import Runtime, persist_updates
from mail_telegram_bot.ui import UI


async def drain(runtime):
    for _ in range(300):
        async with runtime.db.sessions.begin() as s:
            await s.execute(update(Job).where(Job.state == "ready").values(available=now()))
            lanes = list((await s.scalars(select(Job.lane).where(Job.state == "ready").distinct())).all())
        if not lanes:
            await runtime.summaries()
            async with runtime.db.sessions() as s:
                pending = await s.scalar(select(Job.id).where(Job.state == "ready").limit(1))
            if not pending:
                return
        for lane in lanes:
            claimed = await runtime.queue.claim(lane)
            if claimed:
                await runtime.queue.execute(claimed)
    pytest.fail("jobs did not finish")


async def test_complete_check_live_filters_delivers_summarizes_and_health(service, ordinary):
    await live(service.db)
    service.provider.add(ordinary)
    promo = parse_eml((ROOT / "tests/fixtures/Р1.eml").read_bytes(), provider_id="promo", received_ms=3000)
    promo.history_id = "10"
    service.provider.add(promo)
    code = parse_eml((ROOT / "tests/fixtures/code.eml").read_bytes(), provider_id="code", received_ms=4000)
    code.labels, code.history_id = ["SPAM"], "11"
    service.provider.add(code)
    runtime = Runtime(service)
    await service.sync.request()
    await drain(runtime)
    async with service.db.sessions() as s:
        rows = {m.provider_id: m for m in (await s.scalars(select(Message))).all()}
        failures = list((await s.scalars(select(Job).where(Job.state == "failed"))).all())
        assert not failures, [(j.kind, j.error) for j in failures]
        assert rows["promo"].processing == "trashed"
        assert rows["m1"].delivery == rows["code"].delivery == "complete"
        assert (await s.get(Setting, 1)).value["last_success"]
    assert len(service.provider.mutations) == 1
    assert sum(x.get("silent") is False for x in service.telegram.sent) == 1
    summaries = [
        x["text"] for x in service.telegram.sent if x.get("text", "").startswith("почта проверена · ")
    ]
    assert (
        len(summaries) == 1
        and "получено новых писем: 3" in summaries[0]
        and "обработано: 3 из 3" in summaries[0]
    )
    assert (await runtime.health(None)).status == 200
    await service.sync.request()
    await drain(runtime)
    assert len([x for x in service.telegram.sent if "получено новых писем: 0" in x.get("text", "")]) == 1
    assert len(service.provider.mutations) == 1


async def test_review_uses_same_rules_without_external_mutations(service):
    promo = parse_eml((ROOT / "tests/fixtures/Р2.eml").read_bytes(), provider_id="promo", received_ms=3000)
    service.provider.add(promo)
    await service.sync.request()
    await drain(Runtime(service))
    async with service.db.sessions() as s:
        row = await s.scalar(select(Message))
        assert row.decision["action"] == "TRASH" and row.processing == "review" and row.delivery == "complete"
    assert not service.provider.mutations and not service.provider.raw_calls


async def test_aiogram_update_aliases_are_persisted(service):
    from aiogram.types import Update

    event = Update.model_validate(
        {
            "update_id": 50,
            "message": {
                "message_id": 1,
                "date": 1700000000,
                "from": {"id": 123456, "is_bot": False, "first_name": "synthetic"},
                "chat": {"id": 123456, "type": "private"},
                "text": "/start",
            },
        }
    )
    await persist_updates(service.db, [event], service.config, bot_id=777)
    await drain(Runtime(service))
    async with service.db.sessions() as s:
        assert await s.get(Event, 50)
    menu = next(x for x in service.telegram.sent if x.get("text") == "почтовый помощник")
    assert len(menu["rows"]) == 5
    assert menu["rows"][-1][0][0] == "подписки"


@pytest.mark.parametrize(
    "command",
    [
        "menu",
        "settings",
        "rules",
        "unsubscribes",
        "actions",
        "unresolved",
        "filtered",
        "pause_menu",
        "subscriptions",
    ],
)
async def test_every_menu_screen_is_usable(service, command):
    await UI(service).command(job("command", command=command))
    await drain(Runtime(service))
    assert service.telegram.sent and service.telegram.sent[-1]["rows"]


async def test_historical_preview_is_exact_frozen_and_resume_safe(service, ordinary):
    await live(service.db)
    old = copy.deepcopy(ordinary)
    old.provider_id, old.received_ms = "old", 0
    service.provider.add(old)
    service.provider.add(ordinary)
    sent = copy.deepcopy(ordinary)
    sent.provider_id, sent.labels = "sent", ["SENT"]
    service.provider.add(sent)
    wrong = copy.deepcopy(ordinary)
    wrong.provider_id, wrong.sender = "other", "other@sender.example"
    service.provider.add(wrong)
    rule_id = await service.actions.set_sender(ordinary.sender, "ARCHIVE")
    prepare = job("command", command="bulk_prepare", rule_id=rule_id)
    await UI(service).command(prepare)
    await drain(Runtime(service))
    async with service.db.sessions() as s:
        bulk = await s.get(Bulk, prepare.id)
        assert bulk.count == 2 and bulk.state == "preview"
        assert await s.scalar(select(func.count()).select_from(BulkItem)) == 2
    assert not service.provider.mutations
    new = copy.deepcopy(ordinary)
    new.provider_id = "new"
    service.provider.add(new)
    await UI(service).command(job("command", command="bulk_confirm", bulk_id=bulk.id))
    await drain(Runtime(service))
    assert {x[0] for x in service.provider.mutations} == {"m1", "old"}
    assert "INBOX" in service.provider.messages["new"].labels


async def test_retention_preserves_metadata_and_explicit_redelivery_fetches_again(service, ordinary):
    message_id = await save_mail(service, ordinary)
    await service.delivery.plan(message_id)
    await drain(Runtime(service))
    async with service.db.sessions.begin() as s:
        row = await s.get(Message, message_id)
        row.created = now() - timedelta(days=8)
    await Runtime(service).cleanup()
    async with service.db.sessions() as s:
        assert (await s.get(Message, message_id)).content_cipher is None
        assert all(p.content_cipher == "" for p in (await s.scalars(select(Part))).all())
    before = len(service.telegram.sent)
    await UI(service).command(job("command", command="view", message_id=message_id))
    await drain(Runtime(service))
    assert len(service.telegram.sent) > before
    async with service.db.sessions() as s:
        assert (await s.get(Message, message_id)).delivery == "complete"


async def test_page_enqueue_failure_rolls_back_cursor_and_messages(service, ordinary, monkeypatch):
    import mail_telegram_bot.sync as module

    async with service.db.sessions.begin() as s:
        (await s.get(Account, 1)).cursor = "1"
    service.provider.histories[("1", None)] = {
        "historyId": "2",
        "history": [{"messagesAdded": [{"message": {"id": ordinary.provider_id}}]}],
    }
    run_id = await service.sync.request()
    j = job("sync")
    j.run_id = run_id
    real_enqueue = module.enqueue

    async def broken(*args, **kwargs):
        await real_enqueue(*args, **kwargs)
        raise ConnectionError("synthetic crash after queue insert before commit")

    monkeypatch.setattr(module, "enqueue", broken)
    with pytest.raises(ConnectionError):
        await service.sync.page(j)
    async with service.db.sessions() as s:
        assert (await s.get(Account, 1)).cursor == "1"
        assert await s.scalar(select(func.count()).select_from(Message)) == 0
        assert await s.scalar(select(func.count()).select_from(Job).where(Job.kind == "fetch")) == 0
