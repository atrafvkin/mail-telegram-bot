import asyncio
import hashlib
import json
import os
import shutil
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import aiogram
from aiogram.exceptions import TelegramAPIError
from aiohttp import web
from sqlalchemy import delete, func, select, text, update
from sqlalchemy.dialects.postgresql import insert

from .config import StartupError, schedule_times
from .db import Callback, Event, Job, Message, Part, Presentation, Run, Setting, enqueue, now, uid
from .display_repair import DisplayRepair
from .public_pages import PAGES, information
from .queue import Queue
from .schedule import next_check, scheduling_window
from .telegram import authorized
from .ui import UI
from .updates import envelope


def latest_slot(current: datetime, timezone_name: str, schedule: str):
    zone = ZoneInfo(timezone_name)
    local = current.astimezone(zone)
    options = []
    for days in (0, 1, 2):
        date = (local - timedelta(days=days)).date()
        for value in schedule_times(schedule):
            h, m = map(int, value.split(":"))
            candidate = datetime(date.year, date.month, date.day, h, m, tzinfo=zone).astimezone(UTC)
            if candidate <= current:
                options.append(candidate)
    return max(options)


async def persist_updates(db, updates, config, bot_id):
    async with db.sessions.begin() as s:
        setting = await s.get(Setting, 1, with_for_update=True)
        offset = setting.value["poll_offset"]
        for update in updates:
            data = envelope(update)
            offset = max(offset, data["update_id"] + 1)
            if not authorized(data, config.owner_user_id, config.owner_chat_id):
                continue
            callback = data.get("callback_query")
            if callback and callback["message"]["from"]["id"] != bot_id:
                # Telegram can return InaccessibleMessage without a sender for old cards.
                cb = await s.get(Callback, callback["data"])
                message = await s.get(Message, cb.message_id) if cb and cb.message_id else None
                linked = message and (
                    message.card_id == callback["message"]["message_id"]
                    or await s.scalar(
                        select(Part.id)
                        .where(
                            Part.message_id == message.id,
                            Part.telegram_id == callback["message"]["message_id"],
                            Part.state == "sent",
                            Part.kind.in_(["card", "rich", "retired_card", "retired_rich"]),
                        )
                        .limit(1)
                    )
                )
                if not linked or message.card_chat_id not in {None, config.owner_chat_id}:
                    print(
                        json.dumps({"callback_update": data["update_id"], "stage": "rejected_source"}),
                        flush=True,
                    )
                    data["_source_rejected"] = True
            result = await s.execute(
                insert(Event)
                .values(id=data["update_id"], cipher=db.encrypt({**data, "_bot_id": bot_id}))
                .on_conflict_do_nothing()
                .returning(Event.id)
            )
            if result.scalar_one_or_none() is not None:
                await enqueue(
                    s, "event:" + str(data["update_id"]), "ui", "event", {"event_id": data["update_id"]}
                )
                if callback:
                    print(
                        json.dumps({"callback_update": data["update_id"], "stage": "persisted"}), flush=True
                    )
        setting.value = {**setting.value, "poll_offset": offset}
    return offset


async def wait_for_leadership(connection, key):
    # Railway waits for the new HTTP server before stopping the old container.
    # Standby exposes health but starts no polling or queue work until the lock transfers.
    while not await connection.scalar(
        text("select pg_try_advisory_lock(hashtextextended(:key, 0))"), {"key": key}
    ):
        await asyncio.sleep(1)


@asynccontextmanager
async def leadership(engine, key):
    async with engine.connect() as connection:
        await wait_for_leadership(connection, key)
        try:
            yield connection
        finally:
            await connection.execute(
                text("select pg_advisory_unlock(hashtextextended(:key, 0))"), {"key": key}
            )


class Runtime:
    def __init__(self, service):
        self.service, self.db, self.config = service, service.db, service.config
        self.ui = UI(service)
        self.display_repair = DisplayRepair(service)
        self.queue = Queue(
            self.db,
            {
                "sync": service.sync.page,
                "fetch": service.fetch,
                "process": service.process,
                "deliver": service.deliver,
                "parts": service.parts,
                "action": service.action,
                "unsubscribe": service.unsubscribe,
                "notice": service.notice,
                "refresh": service.refresh,
                "bulk_scan": service.bulk_scan,
                "bulk_apply": service.bulk_apply,
                "event": self.ui.event,
                "command": self.ui.command,
                "menu": service.menu,
                "cleanup": service.triage.cleanup,
                "undo_triage": service.triage.undo,
                "repair_keyboard": service.repair_keyboard,
                "display_repair": self.display_repair.repair,
                "check_report": service.reports.send,
                "report_cleanup": service.reports.cleanup,
                "report_observe": service.reports.observe,
            },
        )
        self.started = now()
        self.active = False
        self.last_poll = None

    async def poll(self, bot_id):
        bot = self.service.telegram.bot
        offset = (await self.db.settings())["poll_offset"]
        while True:
            try:
                updates = await bot.get_updates(
                    offset=offset,
                    timeout=25,
                    allowed_updates=["message", "callback_query"],
                    request_timeout=40,
                )
                self.last_poll = now().isoformat()
                for update in updates:
                    data = envelope(update)
                    callback = data.get("callback_query")
                    if callback:
                        permitted = authorized(data, self.config.owner_user_id, self.config.owner_chat_id)
                        try:
                            await bot.answer_callback_query(
                                callback["id"],
                                text="проверяю действие…" if permitted else "доступ только владельцу",
                                show_alert=not permitted,
                            )
                        except TelegramAPIError:
                            print(
                                json.dumps(
                                    {"callback_update": data["update_id"], "stage": "ack_unavailable"}
                                ),
                                flush=True,
                            )
                offset = await persist_updates(self.db, updates, self.config, bot_id)
            except TelegramAPIError as exc:
                if type(exc).__name__ in {"TelegramConflictError", "TelegramUnauthorizedError"}:
                    raise RuntimeError(
                        "telegram polling остановлен: конфликт процесса или токен недействителен"
                    ) from None
                await asyncio.sleep(5)

    async def schedule_tick(self, current=None):
        current = current or now()
        async with self.db.sessions.begin() as s:
            settings = await s.get(Setting, 1, with_for_update=True)
            value = dict(settings.value)
            if value["paused"] or value["access"] not in {"connected", "ok"}:
                return
            if not scheduling_window(current, value["timezone"], value["schedule"]):
                return
            slot = latest_slot(current, value["timezone"], value["schedule"])
            if slot <= datetime.fromisoformat(value["scheduler_checked"]):
                return
            # coalesce while another sync is pending; the next tick resumes overdue work.
            active = await s.scalar(
                select(Job.id).where(Job.kind == "sync", Job.state.in_(["ready", "running"]))
            )
            if active:
                # The existing cursor scan covers the missed slots; do not create a second catch-up.
                settings.value = {**value, "scheduler_checked": current.isoformat()}
                return
            run = Run(id=uid(), automatic=True)
            s.add(run)
            await s.flush()
            await enqueue(s, "schedule:" + slot.isoformat(), "sync", "sync", run_id=run.id, automatic=True)
            local_slot = slot.astimezone(ZoneInfo(value["timezone"]))
            if local_slot.strftime("%H:%M") == schedule_times(value["schedule"])[-1]:
                self.queue.grace_runs[run.id] = slot + timedelta(minutes=30)
            settings.value = {**value, "scheduler_checked": current.isoformat()}

    async def summaries(self):
        async with self.db.sessions.begin() as s:
            runs = list(
                (
                    await s.scalars(
                        select(Run).where(Run.state.in_(["syncing", "processing"])).with_for_update()
                    )
                ).all()
            )
            for run in runs:
                active = await s.scalar(
                    select(Job.id).where(Job.run_id == run.id, Job.state.in_(["ready", "running"])).limit(1)
                )
                if active:
                    continue
                messages = list(
                    (
                        await s.scalars(
                            select(Message).where(Message.run_id == run.id, Message.processing != "excluded")
                        )
                    ).all()
                )
                failed = list(
                    (await s.scalars(select(Job).where(Job.run_id == run.id, Job.state == "failed"))).all()
                )
                failed_messages = {j.payload.get("message_id") for j in failed}
                errors = len(failed) + sum(bool(m.problem) and m.id not in failed_messages for m in messages)
                tg_count = await s.scalar(
                    select(func.count())
                    .select_from(Part)
                    .join(Message)
                    .where(Message.run_id == run.id, Part.state == "sent")
                )
                counts = {
                    "найдено новых": len(messages),
                    "доставлено полностью": sum(m.delivery == "complete" for m in messages),
                    "доставлено частично": sum(m.delivery in {"partial", "sending"} for m in messages),
                    "перенесено в корзину": sum(m.processing == "trashed" for m in messages),
                    "архивировано по личным правилам": sum(m.processing == "archived" for m in messages),
                    "оставлено в системном спаме": sum(m.processing == "spam" for m in messages),
                    "запросов отписки": sum(m.unsubscribe == "запрос отписки отправлен" for m in messages),
                    "ошибок": errors,
                    "telegram-сообщений с содержимым писем": tg_count,
                }
                text_value = (
                    "новых писем нет"
                    if not messages and not errors
                    else "результат проверки\n" + "\n".join(f"{k}: {v}" for k, v in counts.items())
                )
                await self.service.reports.prepare(s, run, text_value)
                run.errors = errors
                run.state = "complete" if not errors else "errors"
                if not errors:
                    settings = await s.get(Setting, 1, with_for_update=True)
                    settings.value = {**settings.value, "last_success": now().isoformat()}

    async def cleanup(self):
        cutoff = now() - timedelta(days=self.config.content_retention_days)
        async with self.db.sessions.begin() as s:
            ids = list(
                (
                    await s.scalars(
                        select(Message.id).where(
                            Message.created < cutoff,
                            Message.delivery.in_(["complete", "not_required"]),
                            Message.content_cipher.is_not(None),
                            ~select(Job.id)
                            .where(
                                Job.payload["message_id"].astext == Message.id,
                                Job.state.in_(["ready", "running"]),
                            )
                            .exists(),
                        )
                    )
                ).all()
            )
            if ids:
                await s.execute(update(Message).where(Message.id.in_(ids)).values(content_cipher=None))
                await s.execute(update(Part).where(Part.message_id.in_(ids)).values(content_cipher=""))
                await s.execute(
                    update(Presentation).where(Presentation.message_id.in_(ids)).values(content_cipher="")
                )
            await s.execute(
                delete(Event).where(
                    Event.created < cutoff,
                    ~select(Job.id)
                    .where(Job.key == func.concat("event:", Event.id), Job.state != "done")
                    .exists(),
                )
            )
            # callbacks on original cards remain usable; menu callbacks have a limited lifetime.
            await s.execute(
                delete(Callback).where(
                    Callback.created < cutoff, Callback.message_id.is_(None), Callback.used.is_(True)
                )
            )
        if self.config.temp_dir.exists():
            for path in self.config.temp_dir.glob("mailbot-*"):
                if (
                    path.is_dir()
                    and not path.is_symlink()
                    and path.stat().st_mtime < (now() - timedelta(days=1)).timestamp()
                ):
                    shutil.rmtree(path)

    async def housekeeping(self):
        count = 0
        while True:
            await self.schedule_tick()
            await self.summaries()
            if count % 120 == 0:
                await self.cleanup()
            count += 1
            await asyncio.sleep(5)

    async def health(self, request):
        try:
            settings = await self.db.settings()
            async with self.db.sessions() as s:
                queued = await s.scalar(
                    select(func.count()).select_from(Job).where(Job.state.in_(["ready", "running"]))
                )
                failed = await s.scalar(select(func.count()).select_from(Job).where(Job.state == "failed"))
            return web.json_response(
                {
                    "status": "ok" if self.active else "standby",
                    "active": self.active,
                    "commit": os.environ.get("RAILWAY_GIT_COMMIT_SHA", "local"),
                    "deployment_id": os.environ.get("RAILWAY_DEPLOYMENT_ID", "local"),
                    "process_started": self.started.isoformat(),
                    "openai_key_configured": bool(getattr(self.config, "openai_api_key", None)),
                    "aiogram": aiogram.__version__,
                    "card_version": 3,
                    "openai_model": getattr(self.config, "openai_model", "gpt-6-luna"),
                    "gpt_enabled": getattr(self.config, "gpt_enabled", True),
                    "schedule": settings["schedule"],
                    "timezone": settings["timezone"],
                    "last_poll": self.last_poll,
                    "mode": settings["mode"],
                    "paused": settings["paused"],
                    "last_success": settings["last_success"],
                    "queue_size": queued,
                    "failed_jobs": failed,
                    "gmail_access": settings["access"],
                    "next_check_moscow": next_check(settings, now()),
                }
            )
        except Exception:
            return web.json_response({"status": "database_unavailable"}, status=503)

    async def metrics(self, request):
        settings = await self.db.settings()
        async with self.db.sessions() as s:
            count = await s.scalar(
                select(func.count()).select_from(Job).where(Job.state.in_(["ready", "running"]))
            )
        last = datetime.fromisoformat(settings["last_success"]).timestamp() if settings["last_success"] else 0
        return web.Response(
            text=f"mailbot_queue_size {count}\nmailbot_last_success_timestamp {last}\n",
            content_type="text/plain",
        )

    async def run(self):
        token_hash = hashlib.sha256(self.config.bot_token.get_secret_value().encode()).hexdigest()
        bot = self.service.telegram.bot
        if (await bot.get_webhook_info()).url:
            raise StartupError("у бота настроен webhook. отключите его перед запуском long polling")
        bot_id = (await bot.get_me()).id
        app = web.Application()
        for path in PAGES:
            app.router.add_get(path, information)
        app.router.add_get("/health", self.health)
        app.router.add_get("/metrics", self.metrics)
        runner = web.AppRunner(app)
        await runner.setup()
        try:
            await web.TCPSite(runner, "0.0.0.0", self.config.port).start()
            async with leadership(self.db.engine, "poll:" + token_hash) as leader:
                self.active = True

                async def leader_watch():
                    while True:
                        await asyncio.sleep(10)
                        await leader.execute(text("select 1"))

                await self.service.triage.migrate_history()
                await self.service.reports.recover()
                await self.display_repair.schedule()
                async with asyncio.TaskGroup() as group:
                    group.create_task(self.poll(bot_id))
                    group.create_task(leader_watch())
                    group.create_task(self.housekeeping())
                    for _ in range(getattr(self.config, "openai_concurrency", 2)):
                        group.create_task(self.queue.worker("presentation"))
                    for lane in (
                        "sync",
                        "fetch",
                        "process",
                        "delivery",
                        "actions",
                        "unsubscribe",
                        "bulk",
                        "ui",
                        "notice",
                        "cleanup",
                    ):
                        group.create_task(self.queue.worker(lane))
        finally:
            self.active = False
            await runner.cleanup()
