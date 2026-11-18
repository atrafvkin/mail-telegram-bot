import asyncio
import json
from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import uuid4

import pytest
from conftest import save_mail
from sqlalchemy import func, select

from mail_telegram_bot.db import Account, Job, Message, Setting
from mail_telegram_bot.schedule import next_check, next_slot
from mail_telegram_bot.verification import ControlledActions, stage_review
from mail_telegram_bot.verification import test_actions as run_action_test


async def test_leader_transfer_waits_without_second_active_worker(service):
    from sqlalchemy import text

    from mail_telegram_bot.runtime import Runtime, leadership

    runtime = Runtime(service)
    assert json.loads((await runtime.health(None)).text)["status"] == "standby"
    key = "test-leader:" + str(uuid4())
    entered = asyncio.Event()
    release = asyncio.Event()

    async def replacement():
        async with leadership(service.db.engine, key):
            entered.set()
            await release.wait()

    async with leadership(service.db.engine, key):
        task = asyncio.create_task(replacement())
        await asyncio.sleep(0.1)
        assert not entered.is_set()
    try:
        await asyncio.wait_for(entered.wait(), 3)
        async with service.db.engine.connect() as third:
            assert not await third.scalar(
                text("select pg_try_advisory_lock(hashtextextended(:key, 0))"), {"key": key}
            )
    finally:
        release.set()
        await task
    # Pooled connections must also release the session-level lock after shutdown.
    async with leadership(service.db.engine, key):
        runtime.active = True
        health = json.loads((await runtime.health(None)).text)
        assert health["status"] == "ok" and health["active"]


async def connect_fixture(service):
    async with service.db.sessions.begin() as s:
        account = await s.get(Account, 1)
        account.email = "owner@recipient.example"
        account.start_ms, account.cursor, account.scan = 999999, "cursor-keep", {"page": "keep"}
        settings = await s.get(Setting, 1)
        settings.value = {
            **settings.value,
            "verified_owner": 123456,
            "verified_chat": 123456,
            "verified_bot": 42,
        }

    class Bot:
        async def get_me(self):
            return SimpleNamespace(id=42)

    service.telegram.bot = Bot()


async def test_one_historical_message_keeps_cursor_and_deduplicates(service, ordinary):
    await connect_fixture(service)
    service.provider.add(ordinary)
    first = await stage_review(service, ordinary.provider_id)
    second = await stage_review(service, ordinary.provider_id)
    assert first == second
    async with service.db.sessions() as s:
        account = await s.get(Account, 1)
        assert (account.start_ms, account.cursor, account.scan) == (999999, "cursor-keep", {"page": "keep"})
        assert await s.scalar(select(func.count()).select_from(Message)) == 1
        assert await s.scalar(select(func.count()).select_from(Job)) == 1
    assert not service.provider.mutations


async def test_one_message_refuses_unverified_owner_and_live(service, ordinary):
    await connect_fixture(service)
    service.provider.add(ordinary)
    service.config.owner_user_id = 99
    with pytest.raises(ValueError, match="verify-owner"):
        await stage_review(service, ordinary.provider_id)
    service.config.owner_user_id = 123456
    async with service.db.sessions.begin() as s:
        setting = await s.get(Setting, 1)
        setting.value = {**setting.value, "mode": "live"}
    with pytest.raises(ValueError, match="review"):
        await stage_review(service, ordinary.provider_id)
    assert not service.provider.mutations


async def test_scoped_archive_trash_undo_keeps_review_and_replays(service, ordinary):
    await connect_fixture(service)
    marker = str(uuid4())
    ordinary.sender = "owner@recipient.example"
    ordinary.headers["to"] = [ordinary.sender]
    ordinary.subject = "[mailbot service test " + marker + "]"
    ordinary.labels = ["INBOX", "UNREAD", "SENT", "CUSTOM"]
    service.provider.add(ordinary)
    result = await run_action_test(service, ordinary.provider_id, marker)
    assert result["mode"] == "review"
    assert all(x["undone"] and x["labels_restored"] for x in result["results"])
    count = len(service.provider.mutations)
    assert set(service.provider.messages[ordinary.provider_id].labels) == set(ordinary.labels)
    await run_action_test(service, ordinary.provider_id, marker)
    assert len(service.provider.mutations) == count
    assert (await service.db.settings())["mode"] == "review"


async def test_scoped_operations_reject_real_message_and_wrong_scope(service, ordinary):
    await connect_fixture(service)
    marker = str(uuid4())
    service.provider.add(ordinary)
    with pytest.raises(ValueError, match="служебное"):
        await run_action_test(service, ordinary.provider_id, marker)
    message_id = await save_mail(
        service, type(ordinary).from_dict({**ordinary.to_dict(), "provider_id": "other"})
    )
    scoped = ControlledActions(
        service.db, service.provider, ordinary.provider_id, "owner@recipient.example", marker
    )
    with pytest.raises(ValueError, match="границы"):
        await scoped.perform(message_id, "TRASH", "outside")
    assert not service.provider.mutations


async def test_undo_rechecks_review_between_phases(service, ordinary):
    from mail_telegram_bot.actions import Actions
    from mail_telegram_bot.db import Action

    message_id = await save_mail(service, ordinary)
    async with service.db.sessions.begin() as s:
        settings = await s.get(Setting, 1)
        settings.value = {**settings.value, "mode": "live"}
    await service.actions.perform(message_id, "ARCHIVE", "archive")
    async with service.db.sessions() as s:
        action = await s.scalar(select(Action).where(Action.key == "archive"))

    class ConcurrentModeChange(Actions):
        async def may_mutate(self, settings, message, automatic=False):
            allowed = await super().may_mutate(settings, message, automatic)
            async with self.db.sessions.begin() as s:
                setting = await s.get(Setting, 1)
                setting.value = {**setting.value, "mode": "review"}
            return allowed

    count = len(service.provider.mutations)
    actions = ConcurrentModeChange(service.db, service.provider)
    assert await actions.undo(action.id) == "режим проверки: почта не изменена"
    assert len(service.provider.mutations) == count


def test_next_slot_moscow_and_disabled_status():
    current = datetime(2026, 11, 14, 17, tzinfo=UTC)
    assert next_slot(current, "Europe/Moscow", "09:00,19:00").isoformat() == "2026-11-15T09:00:00+03:00"
    assert next_slot(current, "UTC", "19:00").hour == 22
    settings = {"paused": True, "access": "connected", "schedule": "09:00,19:00", "timezone": "Europe/Moscow"}
    assert next_check(settings, current) == "на паузе"
    settings.update(paused=False, access="not_connected")
    assert next_check(settings, current) == "после подключения gmail"
    settings["access"] = "connected"
    assert next_check(settings, current) == "15.11.2026 09:00 мск"
    settings["access"] = "ok"  # Synchronizer.page records successful access this way.
    assert next_check(settings, current) == "15.11.2026 09:00 мск"


async def test_scheduler_waits_for_oauth(service):
    from mail_telegram_bot.runtime import Runtime

    async with service.db.sessions.begin() as s:
        setting = await s.get(Setting, 1)
        setting.value = {**setting.value, "scheduler_checked": "2020-01-01T00:00:00+00:00"}
    await Runtime(service).schedule_tick(datetime(2026, 11, 18, 9, tzinfo=UTC))
    async with service.db.sessions() as s:
        assert await s.scalar(select(func.count()).select_from(Job)) == 0
    async with service.db.sessions.begin() as s:
        setting = await s.get(Setting, 1)
        setting.value = {**setting.value, "access": "ok"}
    await Runtime(service).schedule_tick(datetime(2026, 11, 18, 9, tzinfo=UTC))
    async with service.db.sessions() as s:
        assert await s.scalar(select(func.count()).select_from(Job).where(Job.kind == "sync")) == 1


async def test_stored_owner_checks_source_bot_and_avoids_second_poller(service):
    from mail_telegram_bot.runtime import persist_updates
    from mail_telegram_bot.verification import verify_owner

    class Bot:
        async def get_me(self):
            return SimpleNamespace(id=42, username="synthetic_bot")

        async def get_chat(self, chat_id):
            return SimpleNamespace(id=123456, type="private")

        async def get_updates(self, **kwargs):
            pytest.fail("must not compete with cloud polling")

    service.telegram.bot = Bot()
    event = {
        "update_id": 1,
        "message": {"text": "/start", "from": {"id": 123456}, "chat": {"id": 123456, "type": "private"}},
    }
    await persist_updates(service.db, [event], service.config, bot_id=43)
    with pytest.raises(ValueError, match="/start"):
        await verify_owner(service, stored=True)
    event["update_id"] = 2
    await persist_updates(service.db, [event], service.config, bot_id=42)
    assert (await verify_owner(service, stored=True))["owner_verified"]


async def test_owner_accepts_real_aiogram_start_with_nullable_fields(service):
    from aiogram.types import Update

    from mail_telegram_bot.verification import verify_owner

    class Bot:
        async def get_me(self):
            return SimpleNamespace(id=42, username="synthetic_bot")

        async def get_chat(self, chat_id):
            return SimpleNamespace(id=123456, type="private")

        async def get_updates(self, **kwargs):
            return [
                Update.model_validate(
                    {
                        "update_id": 1,
                        "message": {
                            "message_id": 2,
                            "date": 1700000000,
                            "text": "/start",
                            "from": {"id": 123456, "is_bot": False, "first_name": "owner"},
                            "chat": {"id": 123456, "type": "private"},
                        },
                    }
                )
            ]

    service.telegram.bot = Bot()
    assert (await verify_owner(service))["owner_verified"]
