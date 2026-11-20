import asyncio
from contextlib import suppress
from datetime import timedelta

from aiogram.exceptions import TelegramRetryAfter
from sqlalchemy import or_, select, update

from .db import FinanceSource, Job, Message, Resolution, Setting, enqueue, job_origin, now, uid
from .provider import AccessLost
from .schedule import daytime


class Queue:
    def __init__(self, db, handlers):
        self.db, self.handlers = db, handlers
        self.grace_runs = {}
        self.clock = now

    async def claim(self, lane):
        current = self.clock()
        settings = await self.db.settings()
        permitted_runs = [run for run, until in self.grace_runs.items() if current <= until]
        day = daytime(current, settings["timezone"], settings["schedule"])
        async with self.db.sessions.begin() as s:
            job = await s.scalar(
                select(Job)
                .where(
                    Job.lane == lane,
                    or_(Job.automatic.is_(False), day, Job.run_id.in_(permitted_runs)),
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
        origin_token = job_origin.set((job.automatic, job.run_id))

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
            if complete is not False and job.key.startswith("summary:"):
                self.grace_runs.pop(job.run_id, None)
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
                if current.state == "failed" and current.kind in {"finance_fetch", "finance_analyze"}:
                    source = await s.get(FinanceSource, current.payload["source_id"], with_for_update=True)
                    if source and source.state not in {"done", "ignored", "outside", "unavailable"}:
                        source.state, source.problem = "failed", safe_error
                if message_id and current.kind == "action" and not current.payload.get("automatic"):
                    message = await s.get(Message, message_id, with_for_update=True)
                    resolution = await s.scalar(select(Resolution).where(Resolution.key == current.key))
                    if message and message.triage_state != "closed":
                        message.operation_status = (
                            (
                                "правило сохранено. "
                                if resolution and resolution.rule_after
                                else "правило не сохранено. "
                                if current.payload.get("kind", "").startswith("ALWAYS_")
                                else ""
                            )
                            + f"действие с письмом не завершено: {safe_error}. карточка сохранена. "
                            + (
                                "повторите незавершённое действие."
                                if current.state == "failed"
                                else "повтор выполняется автоматически."
                            )
                        )
                        if resolution:
                            resolution.result = message.operation_status
                        await enqueue(
                            s,
                            f"action-feedback:{current.id}:{current.attempts}",
                            "notice",
                            "refresh",
                            {"message_id": message_id},
                            automatic=False,
                        )
                if message_id and current.state == "failed":
                    message = await s.get(Message, message_id, with_for_update=True)
                    if message:
                        if current.kind == "action" and not current.payload.get("automatic"):
                            from .triage import result_menu

                            resolution = await s.scalar(
                                select(Resolution).where(Resolution.key == current.key)
                            )
                            if resolution:
                                resolution.result = f"действие не завершено: {safe_error}. карточка сохранена; повторите незавершённую задачу в последних действиях."
                                if resolution.rule_after:
                                    resolution.result += (
                                        " правило уже сохранено; повтор не создаст его заново."
                                    )
                                message.operation_status = resolution.result
                                await result_menu(s, "failed:" + current.id, resolution.result)
                        message.problem = f"задача {current.kind} не завершена: {safe_error}"
                        if current.kind in {"parts", "deliver"}:
                            message.delivery = "partial"
                    failure = f"задача не завершена: {current.kind}; ошибка: {safe_error}. повтор доступен в последних действиях."
                    if current.kind in {"action", "cleanup"}:
                        from .triage import result_menu

                        await result_menu(
                            s,
                            "job-failed:" + current.id,
                            message.operation_status
                            if current.kind == "action" and message and message.operation_status
                            else failure,
                        )
                    else:
                        await enqueue(s, "job-failed:" + current.id, "notice", "notice", {"text": failure})

        finally:
            job_origin.reset(origin_token)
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
