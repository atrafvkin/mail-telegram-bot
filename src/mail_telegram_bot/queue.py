import asyncio
from contextlib import suppress
from datetime import timedelta

from aiogram.exceptions import TelegramRetryAfter
from sqlalchemy import or_, select, update

from .db import Job, Message, Setting, enqueue, now, uid
from .provider import AccessLost


class Queue:
    def __init__(self, db, handlers):
        self.db, self.handlers = db, handlers

    async def claim(self, lane):
        async with self.db.sessions.begin() as s:
            job = await s.scalar(
                select(Job)
                .where(
                    Job.lane == lane,
                    Job.available <= now(),
                    or_(Job.state == "ready", (Job.state == "running") & (Job.lease_until < now())),
                )
                .order_by(Job.available, Job.id)
                .with_for_update(skip_locked=True)
                .limit(1)
            )
            if not job:
                return None
            job.state, job.lease_token, job.lease_until = "running", uid(), now() + timedelta(seconds=90)
            return job

    async def renew(self, job):
        while True:
            await asyncio.sleep(20)
            async with self.db.sessions.begin() as s:
                result = await s.execute(
                    update(Job)
                    .where(Job.id == job.id, Job.lease_token == job.lease_token, Job.state == "running")
                    .values(lease_until=now() + timedelta(seconds=90))
                )
                if result.rowcount != 1:
                    raise RuntimeError("потеря аренды задачи")

    async def execute(self, job):
        async def operation():
            return await self.handlers[job.kind](job)

        heartbeat = asyncio.create_task(self.renew(job))
        operation_task = asyncio.create_task(operation())
        try:
            done, _ = await asyncio.wait({heartbeat, operation_task}, return_when=asyncio.FIRST_COMPLETED)
            if heartbeat in done:
                heartbeat.result()
                raise RuntimeError("heartbeat остановлен")
            complete = operation_task.result()
            async with self.db.sessions.begin() as s:
                await s.execute(
                    update(Job)
                    .where(Job.id == job.id, Job.lease_token == job.lease_token)
                    .values(
                        state="done" if complete is not False else "ready",
                        lease_until=None,
                        available=now() + timedelta(seconds=1),
                        error=None,
                    )
                )
        except Exception as exc:
            delay = (
                exc.retry_after if isinstance(exc, TelegramRetryAfter) else min(300, 2 ** (job.attempts + 1))
            )
            safe_error = type(exc).__name__
            async with self.db.sessions.begin() as s:
                current = await s.get(Job, job.id, with_for_update=True)
                if current.lease_token != job.lease_token:
                    raise RuntimeError("потеря аренды при сохранении ошибки") from exc
                if not isinstance(exc, TelegramRetryAfter):
                    current.attempts += 1
                current.state = "failed" if current.attempts >= 5 else "ready"
                current.available, current.error, current.lease_until = (
                    now() + timedelta(seconds=delay),
                    safe_error,
                    None,
                )
                if isinstance(exc, AccessLost):
                    settings = await s.get(Setting, 1, with_for_update=True)
                    if settings.value.get("access") != "lost":
                        await enqueue(
                            s,
                            "access-lost:" + uid(),
                            "notice",
                            "notice",
                            {
                                "text": "доступ к gmail потерян. выполните mailbot oauth, затем повторите ошибки в настройках."
                            },
                        )
                    settings.value = {**settings.value, "access": "lost"}
                message_id = current.payload.get("message_id")
                if message_id and current.state == "failed":
                    message = await s.get(Message, message_id, with_for_update=True)
                    if message:
                        message.problem = f"задача {current.kind} не завершена: {safe_error}"
                        if current.kind in {"parts", "deliver"}:
                            message.delivery = "partial"
                    await enqueue(
                        s,
                        "job-failed:" + current.id,
                        "notice",
                        "notice",
                        {
                            "text": f"задача не завершена: {current.kind}; ошибка: {safe_error}. повтор доступен в настройках и списке писем."
                        },
                    )
        finally:
            heartbeat.cancel()
            operation_task.cancel()
            for task in (heartbeat, operation_task):
                with suppress(asyncio.CancelledError, Exception):
                    await task

    async def worker(self, lane):
        while True:
            job = await self.claim(lane)
            if job:
                await self.execute(job)
            else:
                await asyncio.sleep(0.5)
