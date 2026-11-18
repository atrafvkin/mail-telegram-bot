import copy
from datetime import timedelta

import pytest
from aiogram.exceptions import TelegramRetryAfter
from conftest import ROOT, job, legacy_plan, live, save_mail
from sqlalchemy import func, select

from mail_telegram_bot.db import (
    Account,
    Action,
    Callback,
    Event,
    Job,
    Message,
    Part,
    SenderRule,
    Setting,
    enqueue,
    now,
)
from mail_telegram_bot.mime import parse_eml
from mail_telegram_bot.provider import ProviderError
from mail_telegram_bot.queue import Queue
from mail_telegram_bot.runtime import Runtime, persist_updates
from mail_telegram_bot.ui import UI


async def drain_delivery(service, message_id):
    for _ in range(50):
        if await service.delivery.part(message_id):
            return
    pytest.fail("delivery did not terminate")


async def test_ordinary_full_delivery_does_not_mutate_mail(service, ordinary):
    message_id = await save_mail(service, ordinary)
    await service.delivery.plan(message_id)
    await drain_delivery(service, message_id)
    assert ordinary.text in "".join(x.get("text", "") for x in service.telegram.sent)
    assert not service.provider.mutations
    async with service.db.sessions() as s:
        message = await s.get(Message, message_id)
        assert message.delivery == "complete"
        parts = list((await s.scalars(select(Part))).all())
        assert all(p.state == "sent" for p in parts)
    assert len(service.telegram.sent[0]["rows"][0]) == 3
    assert len(service.telegram.sent[0]["rows"][1]) == 2


async def test_all_nested_inline_duplicate_attachments_and_retry_only_failed(service):
    mail = parse_eml((ROOT / "tests/fixtures/attachments.eml").read_bytes(), received_ms=2000)
    assert len(mail.attachments) == 4 and mail.nested_mail and mail.html_present
    message_id = await save_mail(service, mail)
    service.telegram.fail_name = "../../inline.png"
    await legacy_plan(service, message_id)
    with pytest.raises(TelegramRetryAfter):
        await drain_delivery(service, message_id)
    assert len([x for x in service.telegram.sent if x.get("name") == "same.txt"]) == 2
    async with service.db.sessions() as s:
        refresh = await s.scalar(select(Job).where(Job.kind == "refresh"))
        assert refresh is not None and refresh.payload["message_id"] == message_id
    await service.refresh(refresh)
    assert "ожидается повтор" in service.telegram.edits[-1][1]
    await drain_delivery(service, message_id)
    documents = [x for x in service.telegram.sent if "name" in x]
    assert len(documents) == 5  # four original files plus original.eml
    assert [x["bytes"] for x in documents if x["name"] == "same.txt"] == [b"first", b"second"]
    assert all(x["reply"] == 1 for x in documents)
    assert not list(service.config.temp_dir.iterdir())


async def test_oversized_is_visible_partial_and_not_downloaded(service):
    mail = parse_eml((ROOT / "tests/fixtures/attachments.eml").read_bytes(), received_ms=2000)
    mail.attachments[0].size = service.config.telegram_document_limit + 1
    message_id = await save_mail(service, mail)
    await service.delivery.plan(message_id)
    await drain_delivery(service, message_id)
    async with service.db.sessions() as s:
        message = await s.get(Message, message_id)
        assert message.delivery == "partial"
        blocked = await s.scalar(select(Part).where(Part.state == "blocked"))
        assert "same.txt" in blocked.problem
        notice = await s.scalar(select(Job).where(Job.key == "warning:" + blocked.id))
        assert "доставлено частично" in notice.payload["text"]
    assert mail.attachments[0].key not in service.provider.downloads


async def test_sender_rule_rechecks_unstarted_but_finishes_started_files(service, ordinary):
    await live(service.db)
    message_id = await save_mail(service, ordinary)
    await service.actions.set_sender(ordinary.sender, "TRASH")
    await service.delivery.plan(message_id)
    async with service.db.sessions() as s:
        assert (await s.get(Message, message_id)).started is False
    assert not service.telegram.sent
    await service.actions.set_sender(ordinary.sender, "SHOW")
    await service.delivery.plan(message_id)
    await service.delivery.part(message_id)
    await service.actions.set_sender(ordinary.sender, "TRASH")
    await drain_delivery(service, message_id)
    async with service.db.sessions() as s:
        assert (await s.get(Message, message_id)).delivery == "complete"


async def test_actions_are_message_level_idempotent_and_reconcile_crash(service, ordinary):
    await live(service.db)
    ordinary.labels += ["UNREAD", "CUSTOM"]
    message_id = await save_mail(service, ordinary)
    reply = copy.deepcopy(ordinary)
    reply.provider_id = "m2"
    service.provider.add(reply)
    service.provider.crash_after_mutation = True
    with pytest.raises(ConnectionError):
        await service.actions.perform(message_id, "TRASH", "one", expected_revision=0)
    assert await service.actions.perform(message_id, "TRASH", "one", expected_revision=0) == "done"
    assert await service.actions.perform(message_id, "TRASH", "one", expected_revision=0) == "done"
    assert len(service.provider.mutations) == 1
    assert "INBOX" in service.provider.messages["m2"].labels
    async with service.db.sessions() as s:
        action = await s.scalar(select(Action).where(Action.key == "one"))
        action_id = action.id
    assert await service.actions.undo(action_id) == "отменено"
    assert set(service.provider.messages["m1"].labels) == set(ordinary.labels)


async def test_stale_card_does_not_restore_trash_and_undo_preserves_later_changes(service, ordinary):
    await live(service.db)
    message_id = await save_mail(service, ordinary)
    await service.provider.trash(ordinary.provider_id)
    assert await service.actions.perform(message_id, "KEEP", "stale", expected_revision=0) == "stale"
    assert len(service.provider.mutations) == 1
    assert "TRASH" in service.provider.messages[ordinary.provider_id].labels


async def test_undo_refuses_even_labels_toggled_back_after_bot_action(service, ordinary):
    await live(service.db)
    message_id = await save_mail(service, ordinary)
    assert await service.actions.perform(message_id, "ARCHIVE", "archive", expected_revision=0) == "done"
    async with service.db.sessions() as s:
        action = await s.scalar(select(Action).where(Action.key == "archive"))
    await service.provider.modify(ordinary.provider_id, ["CUSTOM"], [])
    await service.provider.modify(ordinary.provider_id, [], ["CUSTOM"])
    assert "поздние изменения сохранены" in await service.actions.undo(action.id)


async def test_review_never_calls_mutations(service, ordinary):
    message_id = await save_mail(service, ordinary)
    assert await service.actions.perform(message_id, "TRASH", "review") == "review"
    assert not service.provider.mutations


async def test_sync_pagination_transaction_replay_read_messages_new_thread_reply(service, ordinary):
    db = service.db
    async with db.sessions.begin() as s:
        account = await s.get(Account, 1)
        account.cursor = "1"
    service.provider.head = "12"
    service.provider.add(ordinary)
    reply = copy.deepcopy(ordinary)
    reply.provider_id = "m2"
    service.provider.add(reply)
    service.provider.histories[("1", None)] = {
        "historyId": "12",
        "nextPageToken": "p2",
        "history": [{"id": "10", "messagesAdded": [{"message": {"id": "m1"}}]}],
    }
    service.provider.histories[("1", "p2")] = ProviderError(503, "synthetic transient")
    run_id = await service.sync.request()
    sync_job = job("sync")
    sync_job.run_id = run_id
    assert await service.sync.page(sync_job) is False
    with pytest.raises(ProviderError):
        await service.sync.page(sync_job)
    async with db.sessions() as s:
        account = await s.get(Account, 1)
        assert account.cursor == "1" and account.scan["token"] == "p2"
        assert await s.scalar(select(func.count()).select_from(Message)) == 1
        assert await s.scalar(select(func.count()).select_from(Job).where(Job.kind == "fetch")) == 1
    service.provider.histories[("1", "p2")] = {
        "historyId": "12",
        "history": [{"messagesAdded": [{"message": {"id": "m1"}}, {"message": {"id": "m2"}}]}],
    }
    assert await service.sync.page(sync_job)
    async with db.sessions() as s:
        assert (await s.get(Account, 1)).cursor == "12"
        jobs = list((await s.scalars(select(Job).where(Job.kind == "fetch"))).all())
    for fetch_job in jobs:
        await service.fetch(fetch_job)
    async with db.sessions() as s:
        assert (
            await s.scalar(select(func.count()).select_from(Message).where(Message.processing == "loaded"))
            == 2
        )
    assert all("is:unread" not in str(r) for r in service.provider.requests)


async def test_expired_history_recovery_respects_start_and_deduplication(service, ordinary):
    async with service.db.sessions.begin() as s:
        (await s.get(Account, 1)).cursor = "expired"
    await save_mail(service, ordinary)
    old = copy.deepcopy(ordinary)
    old.provider_id, old.received_ms = "old", 999
    service.provider.add(old)
    service.provider.histories[("expired", None)] = ProviderError(404, "expired")
    run_id = await service.sync.request()
    j = job("sync")
    j.run_id = run_id
    assert await service.sync.page(j) is False
    assert await service.sync.page(j) is False
    assert await service.sync.page(j) is True
    async with service.db.sessions() as s:
        jobs = list((await s.scalars(select(Job).where(Job.kind == "fetch"))).all())
    assert len(jobs) == 1
    await service.fetch(jobs[0])
    async with service.db.sessions() as s:
        assert await s.scalar(select(func.count()).select_from(Message)) == 2
        old_row = await s.scalar(select(Message).where(Message.provider_id == "old"))
        assert old_row.processing == "excluded"


async def test_initialization_race_is_closed_by_history(service, ordinary):
    service.provider.pages[None] = {"messages": []}
    service.provider.add(ordinary)
    service.provider.histories[("100", None)] = {
        "historyId": "101",
        "history": [{"messagesAdded": [{"message": {"id": "m1"}}]}],
    }
    run_id = await service.sync.request()
    j = job("sync")
    j.run_id = run_id
    assert await service.sync.page(j) is False
    assert await service.sync.page(j) is True
    async with service.db.sessions() as s:
        assert await s.scalar(select(func.count()).select_from(Message)) == 1


async def test_foreign_and_repeated_events_callbacks_are_durable_and_deduplicated(service, ordinary):
    message_id = await save_mail(service, ordinary)
    await service.delivery.plan(message_id)
    await drain_delivery(service, message_id)
    async with service.db.sessions() as s:
        callback = await s.scalar(select(Callback).where(Callback.command == "TRASH"))
    event = {
        "update_id": 123,
        "callback_query": {
            "id": "q",
            "from": {"id": 123456},
            "data": callback.id,
            "message": {"message_id": 1, "chat": {"id": 123456, "type": "private"}, "from": {"id": 777}},
        },
    }
    foreign = copy.deepcopy(event)
    foreign["update_id"] = 124
    foreign["callback_query"]["from"]["id"] = 666
    await persist_updates(service.db, [event, event, foreign], service.config, bot_id=777)
    async with service.db.sessions() as s:
        assert await s.scalar(select(func.count()).select_from(Event)) == 1
        assert (await s.get(Setting, 1)).value["poll_offset"] == 125
        j = await s.scalar(select(Job).where(Job.kind == "event"))
    ui = UI(service)
    await ui.event(j)
    await ui.event(j)
    async with service.db.sessions() as s:
        assert await s.scalar(select(func.count()).select_from(Job).where(Job.kind == "command")) == 1
    assert not service.provider.mutations


async def test_queue_failure_does_not_stop_worker_and_claims_exclusive(service):
    async def failing(j):
        raise ConnectionError("synthetic")

    queue = Queue(service.db, {"broken": failing})
    async with service.db.sessions.begin() as s:
        await enqueue(s, "one", "test", "broken")
    first = await queue.claim("test")
    assert first and await queue.claim("test") is None
    await queue.execute(first)
    async with service.db.sessions() as s:
        persisted = await s.get(Job, first.id)
        assert persisted.state == "ready" and persisted.attempts == 1


async def test_settings_rules_pause_survive_bootstrap_and_schedule_coalesces(service, ordinary):
    await service.actions.set_sender(ordinary.sender, "TRASH")
    async with service.db.sessions.begin() as s:
        settings = await s.get(Setting, 1)
        settings.value = {
            **settings.value,
            "schedule": "08:30,20:30",
            "access": "connected",
            "paused": True,
            "scheduler_checked": (now() - timedelta(days=10)).isoformat(),
        }
    await service.db.bootstrap(service.config)
    runtime = Runtime(service)
    await runtime.schedule_tick(now().replace(hour=9, minute=0, second=0, microsecond=0) + timedelta(days=1))
    async with service.db.sessions() as s:
        assert (await s.get(Setting, 1)).value["schedule"] == "08:30,20:30"
        assert await s.scalar(select(func.count()).select_from(Job).where(Job.kind == "sync")) == 0
    async with service.db.sessions.begin() as s:
        settings = await s.get(Setting, 1)
        settings.value = {**settings.value, "paused": False}
    await runtime.schedule_tick(now().replace(hour=9, minute=0, second=0, microsecond=0) + timedelta(days=1))
    await runtime.schedule_tick(now().replace(hour=9, minute=0, second=0, microsecond=0) + timedelta(days=1))
    async with service.db.sessions() as s:
        assert await s.scalar(select(func.count()).select_from(Job).where(Job.kind == "sync")) == 1
    await service.actions.set_sender(ordinary.sender, "OFF")
    async with service.db.sessions() as s:
        rule = await s.scalar(select(SenderRule))
        assert not rule.enabled and rule.version == 2
    assert not service.provider.mutations


async def test_pause_stops_auto_but_manual_button_remains_available(service, ordinary):
    await live(service.db)
    message_id = await save_mail(service, ordinary)
    async with service.db.sessions.begin() as s:
        settings = await s.get(Setting, 1)
        settings.value = {**settings.value, "paused": True}
    assert await service.actions.perform(message_id, "TRASH", "auto", automatic=True) == "paused"
    assert await service.actions.perform(message_id, "ARCHIVE", "manual", expected_revision=0) == "done"


async def test_real_alembic_schema_matches_models(service):
    from alembic.autogenerate import compare_metadata
    from alembic.migration import MigrationContext

    from mail_telegram_bot.db import Base

    async with service.db.engine.connect() as conn:
        differences = await conn.run_sync(
            lambda sync_conn: compare_metadata(MigrationContext.configure(sync_conn), Base.metadata)
        )
    assert differences == []
