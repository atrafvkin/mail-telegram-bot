from datetime import UTC, datetime
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import func, select, update
from test_end_to_end import drain

from mail_telegram_bot.config import Config
from mail_telegram_bot.db import Account, Job, Message, Run, Setting, enqueue
from mail_telegram_bot.runtime import Runtime
from mail_telegram_bot.schedule import next_slot

SCHEDULE = "10:00,12:00,14:00,16:00,18:00,20:00,22:00"


def moscow(hour, minute=0, day=18):
    return datetime(2026, 11, day, hour, minute, tzinfo=ZoneInfo("Europe/Moscow")).astimezone(UTC)


async def settings(db):
    async with db.sessions.begin() as s:
        row = await s.get(Setting, 1)
        row.value = {
            **row.value,
            "schedule": SCHEDULE,
            "timezone": "Europe/Moscow",
            "access": "ok",
            "scheduler_checked": moscow(0, day=17).isoformat(),
        }


@pytest.mark.parametrize("hour", [10, 12, 14, 16, 18, 20, 22])
async def test_all_seven_fixed_slots(service, hour):
    await settings(service.db)
    runtime = Runtime(service)
    await runtime.schedule_tick(moscow(hour))
    await runtime.schedule_tick(moscow(hour))
    async with service.db.sessions() as s:
        jobs = list((await s.scalars(select(Job))).all())
        assert len(jobs) == 1 and jobs[0].automatic
        assert jobs[0].key == "schedule:" + moscow(hour).isoformat()
        assert (await s.get(Run, jobs[0].run_id)).automatic
    assert (
        next_slot(moscow(hour), "Europe/Moscow", SCHEDULE) == moscow(hour + 2)
        if hour < 22
        else next_slot(moscow(hour), "Europe/Moscow", SCHEDULE) == moscow(10, day=19)
    )
    assert Config.model_fields["initial_schedule"].default == SCHEDULE


@pytest.mark.parametrize("hour,minute", [(0, 0), (9, 0), (9, 59), (22, 1), (23, 0)])
async def test_no_night_scan_or_background_notifications_after_restart(service, hour, minute):
    await settings(service.db)
    async with service.db.sessions.begin() as s:
        await enqueue(s, "old-notice", "notice", "notice", {"text": "background"}, automatic=True)
        await enqueue(s, "manual-notice", "notice", "notice", {"text": "manual"})
    runtime = Runtime(service)
    runtime.queue.clock = lambda: moscow(hour, minute)
    await runtime.schedule_tick(moscow(hour, minute))
    async with service.db.sessions() as s:
        assert await s.scalar(select(func.count()).select_from(Job).where(Job.kind == "sync")) == 0
    claimed = await runtime.queue.claim("notice")
    assert claimed.key == "manual-notice"
    await runtime.queue.execute(claimed)
    assert await runtime.queue.claim("notice") is None
    assert [x["text"] for x in service.telegram.sent] == ["manual"]


async def test_morning_catches_night_mail_from_preserved_cursor_once(service, ordinary):
    await settings(service.db)
    service.provider.add(ordinary)
    service.provider.histories[("500", None)] = {
        "historyId": "501",
        "history": [{"messagesAdded": [{"message": {"id": ordinary.provider_id}}]}],
    }
    async with service.db.sessions.begin() as s:
        account = await s.get(Account, 1)
        account.cursor = "500"
    runtime = Runtime(service)
    runtime.queue.clock = lambda: moscow(3)
    await runtime.schedule_tick(moscow(3))
    assert not service.provider.requests
    runtime = Runtime(service)  # fresh nighttime process has no remembered grace.
    runtime.queue.clock = lambda: moscow(10)
    await runtime.schedule_tick(moscow(10))
    await runtime.schedule_tick(moscow(10))
    await drain(runtime)
    await runtime.schedule_tick(moscow(10, 1))
    assert [x for x in service.provider.requests if x[0] == "history"] == [("history", "500", None)]
    assert not [x for x in service.provider.requests if x[0] == "list"]
    async with service.db.sessions() as s:
        assert (await s.get(Account, 1)).cursor == "501"
        assert await s.scalar(select(func.count()).select_from(Message)) == 1
    assert len([x for x in service.telegram.sent if "blocks" in x]) == 1


async def test_22_grace_only_current_run_until_summary_and_never_after_restart(service):
    await settings(service.db)
    runtime = Runtime(service)
    runtime.queue.clock = lambda: moscow(22, 5)
    await runtime.schedule_tick(moscow(22))
    async with service.db.sessions.begin() as s:
        run = await s.scalar(select(Run))
        await s.execute(update(Job).values(state="done"))
        await enqueue(s, "last-card", "notice", "notice", {"text": "last"}, run.id, automatic=True)
        await enqueue(s, "old-retry", "notice", "notice", {"text": "old"}, automatic=True)
    claimed = await runtime.queue.claim("notice")
    assert claimed.key == "last-card"
    await runtime.queue.execute(claimed)
    await runtime.summaries()
    claimed = await runtime.queue.claim("notice")
    assert claimed.key.startswith("summary:")
    await runtime.queue.execute(claimed)
    assert not runtime.queue.grace_runs and await runtime.queue.claim("notice") is None
    async with service.db.sessions.begin() as s:
        await enqueue(s, "late-retry", "notice", "notice", {"text": "late"}, run.id, automatic=True)
    fresh = Runtime(service)
    fresh.queue.clock = lambda: moscow(22, 6)
    assert await fresh.queue.claim("notice") is None
    fresh.queue.clock = lambda: moscow(10, day=19)
    assert await fresh.queue.claim("notice") is not None


async def test_explicit_manual_check_resumes_pending_auto_scan_at_night(service):
    await settings(service.db)
    runtime = Runtime(service)
    await runtime.schedule_tick(moscow(20))
    runtime.queue.clock = lambda: moscow(1, day=19)
    assert await runtime.queue.claim("sync") is None
    run_id = await service.sync.request()
    claimed = await runtime.queue.claim("sync")
    assert claimed.run_id == run_id and not claimed.automatic
    await runtime.queue.execute(claimed)
    async with service.db.sessions() as s:
        assert not (await s.get(Run, run_id)).automatic


async def test_pause_does_not_reset_or_consume_slot(service):
    await settings(service.db)
    async with service.db.sessions.begin() as s:
        row = await s.get(Setting, 1)
        row.value = {**row.value, "paused": True, "mode": "live"}
    before = await service.db.settings()
    await Runtime(service).schedule_tick(moscow(10))
    assert await service.db.settings() == before
    assert await service.sync.request() is None


async def test_catchup_coalesces_with_existing_scan(service):
    await settings(service.db)
    runtime = Runtime(service)
    await runtime.schedule_tick(moscow(10))
    await runtime.schedule_tick(moscow(18))
    async with service.db.sessions.begin() as s:
        await s.execute(update(Job).values(state="done"))
    await runtime.schedule_tick(moscow(18, 1))
    async with service.db.sessions() as s:
        assert await s.scalar(select(func.count()).select_from(Run)) == 1
