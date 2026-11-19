"""One confirmed current report; sending and deleting have independent journals."""

from datetime import UTC, datetime, timedelta

from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from sqlalchemy import select, text, update
from sqlalchemy.dialects.postgresql import insert

from .db import CheckReport, Event, Job, Run, enqueue, now, uid
from .telegram import authorized


class Reports:
    def __init__(self, service):
        self.db, self.telegram, self.config = service.db, service.telegram, service.config

    async def lock(self, connection):
        await connection.execute(
            text("select pg_advisory_xact_lock(hashtextextended(:key,0))"),
            {"key": f"check-report:1:{self.config.owner_chat_id}"},
        )

    async def prepare(self, s, run, body):
        await s.execute(
            insert(CheckReport)
            .values(
                id=uid(),
                account_id=1,
                chat_id=self.config.owner_chat_id,
                run_id=run.id,
                run_created=run.created,
                body=body,
            )
            .on_conflict_do_nothing(index_elements=["account_id", "chat_id", "run_id"])
        )
        await enqueue(
            s,
            "summary:" + run.id,
            "notice",
            "check_report",
            run_id=run.id,
            automatic=run.automatic,
        )

    async def current(self, s):
        return await s.scalar(
            select(CheckReport).where(
                CheckReport.account_id == 1,
                CheckReport.chat_id == self.config.owner_chat_id,
                CheckReport.is_current.is_(True),
            )
        )

    @staticmethod
    def rank(report):
        return report.run_created, report.run_id or report.id

    async def promote(self, s, report):
        current = await self.current(s)
        if not current or self.rank(report) > self.rank(current):
            if current:
                current.is_current = False
                await s.flush()  # release the partial unique index before promotion
            report.is_current = True
        await s.flush()
        old = list(
            await s.scalars(
                select(CheckReport).where(
                    CheckReport.account_id == 1,
                    CheckReport.chat_id == self.config.owner_chat_id,
                    CheckReport.state == "sent",
                    CheckReport.is_current.is_(False),
                    CheckReport.delete_state.in_(["none", "pending", "failed"]),
                )
            )
        )
        for item in old:
            item.delete_state = "pending"
            # A fresh report retries past failures, but never permanent/age restrictions.
            await enqueue(
                s,
                f"report-clean:{report.id}:{item.id}",
                "notice",
                "report_cleanup",
                {"report_id": item.id},
                automatic=False,
            )

    async def send(self, job):
        async with self.db.engine.begin() as connection:
            await self.lock(connection)
            async with self.db.sessions.begin() as s:
                report = await s.scalar(
                    select(CheckReport)
                    .where(
                        CheckReport.run_id == job.run_id,
                        CheckReport.account_id == 1,
                        CheckReport.chat_id == self.config.owner_chat_id,
                    )
                    .with_for_update()
                )
                if not report:
                    # Pending summaries from the previous version also enter this journal.
                    run = await s.get(Run, job.run_id)
                    if not run or not job.key.startswith("summary:") or not job.payload.get("text"):
                        raise ValueError("не найден запуск отчёта")
                    await self.prepare(s, run, job.payload["text"])
                    report = await s.scalar(select(CheckReport).where(CheckReport.run_id == run.id))
                if report.state == "sent":
                    await self.promote(s, report)
                    return True
                if report.state in {"sending", "uncertain"}:
                    report.state = "uncertain"
                    report.problem = "отправка не подтверждена; нужна сверка чата, повтор остановлен"
                    return True
                if report.state == "superseded":
                    return True
                current = await self.current(s)
                if current and self.rank(current) > self.rank(report):
                    report.state = "superseded"
                    return True
                report.state, report.problem = "sending", None
                report_id, body = report.id, report.body
            try:
                sent = await self.telegram.text(body)
            except (TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter):
                # Telegram explicitly rejected the request. Retrying cannot duplicate a send.
                async with self.db.sessions.begin() as s:
                    report = await s.get(CheckReport, report_id)
                    report.state = "prepared"
                raise
            except Exception as exc:
                async with self.db.sessions.begin() as s:
                    report = await s.get(CheckReport, report_id)
                    report.state, report.problem = "uncertain", type(exc).__name__
                return True
            # If this commit fails, the durable sending state prevents a blind retry.
            async with self.db.sessions.begin() as s:
                report = await s.get(CheckReport, report_id, with_for_update=True)
                report.telegram_id, report.sent_at = int(sent), getattr(sent, "date", None) or now()
                report.state = "sent"
                report.proof = {"source": "bot_api", "chat_id": report.chat_id, "message_id": int(sent)}
                await self.promote(s, report)
            return True

    async def reconcile(self, report_id, observed, bot_id):
        """Bind an uncertain send only to an exact, independently observed bot message.

        observed uses Bot API message ids, not the owner's MTProto message-id space.
        The operator must obtain the bot-side id from a verified reply/forward/edit result.
        """
        async with self.db.engine.begin() as connection:
            await self.lock(connection)
            async with self.db.sessions.begin() as s:
                report = await s.get(CheckReport, report_id, with_for_update=True)
                if (
                    not report
                    or report.state not in {"sending", "uncertain"}
                    or observed["chat_id"] != report.chat_id
                    or observed["from_id"] != bot_id
                    or observed["text"] != report.body
                ):
                    raise ValueError("сообщение не подтверждает отправку отчёта")
                report.telegram_id, report.sent_at = observed["message_id"], observed["date"]
                report.state, report.problem = "sent", None
                report.proof = {"source": "verified_history", "bot_id": bot_id}
                await self.promote(s, report)

    async def observe(self, job):
        """Owner reply exposes the exact Bot API id, unlike MTProto history ids.

        /check replies can adopt a legacy report only with an exact saved summary job
        and matching send time. /report <id> explicitly reconciles an uncertain send.
        """
        async with self.db.sessions() as s:
            event = await s.get(Event, job.payload["event_id"])
            data = self.db.decrypt(event.cipher)
        if not authorized(data, self.config.owner_user_id, self.config.owner_chat_id):
            return True
        message = data.get("message", {})
        reply = message.get("report_reply", {})
        if (
            reply.get("from", {}).get("id") != data.get("_bot_id")
            or reply.get("chat", {}).get("id") != self.config.owner_chat_id
            or not reply.get("date")
            or not reply.get("message_id")
        ):
            return True
        sent_at = datetime.fromtimestamp(reply["date"], UTC)
        pieces = message.get("text", "").split(maxsplit=1)
        if pieces[0].split("@")[0] == "/report" and len(pieces) == 2:
            await self.reconcile(
                pieces[1],
                {
                    "chat_id": self.config.owner_chat_id,
                    "from_id": data["_bot_id"],
                    "message_id": reply["message_id"],
                    "date": sent_at,
                    "text": reply["text"],
                },
                data["_bot_id"],
            )
            return True
        async with self.db.engine.begin() as connection:
            await self.lock(connection)
            async with self.db.sessions.begin() as s:
                known = await s.scalar(
                    select(CheckReport).where(
                        CheckReport.chat_id == self.config.owner_chat_id,
                        CheckReport.telegram_id == reply["message_id"],
                    )
                )
                if known:
                    return True
                candidates = list(
                    await s.scalars(
                        select(Job).where(
                            Job.key.startswith("summary:"),
                            Job.kind == "notice",
                            Job.state == "done",
                            Job.payload["text"].astext == reply["text"],
                            Job.available >= sent_at,
                            Job.available < sent_at + timedelta(seconds=15),
                        )
                    )
                )
                if len(candidates) != 1:
                    return True
                run = await s.get(Run, candidates[0].run_id)
                if not run or run.created > sent_at:
                    return True
                if await s.scalar(select(CheckReport.id).where(CheckReport.run_id == run.id)):
                    return True
                report = CheckReport(
                    id=uid(),
                    chat_id=self.config.owner_chat_id,
                    run_id=run.id,
                    run_created=run.created,
                    body=reply["text"],
                    state="sent",
                    telegram_id=reply["message_id"],
                    sent_at=sent_at,
                    proof={
                        "source": "owner_reply",
                        "event_id": event.id,
                        "job_id": candidates[0].id,
                        "bot_id": data["_bot_id"],
                    },
                )
                s.add(report)
                await s.flush()
                await self.promote(s, report)
        return True

    async def cleanup(self, job):
        async with self.db.engine.begin() as connection:
            await self.lock(connection)
            async with self.db.sessions.begin() as s:
                report = await s.get(CheckReport, job.payload["report_id"], with_for_update=True)
                current = await self.current(s)
                if (
                    not report
                    or not current
                    or report.is_current
                    or report.state != "sent"
                    or report.chat_id != self.config.owner_chat_id
                    or report.account_id != 1
                    or not report.telegram_id
                    or not report.proof
                    or self.rank(report) >= self.rank(current)
                    or report.delete_state not in {"none", "pending", "failed"}
                ):
                    return True
                if not report.sent_at or report.sent_at <= now() - timedelta(hours=48):
                    report.delete_state = "retained_age"
                    report.problem = "bot api: сообщение старше 48 часов или дата не подтверждена"
                    return True
                report.delete_attempts += 1
                report.delete_state = "pending"
                telegram_id = report.telegram_id
            state, problem = "deleted", None
            try:
                await self.telegram.delete(telegram_id)
            except TelegramBadRequest as exc:
                error = str(exc).lower()
                if "message to delete not found" in error:
                    state = "absent"
                elif "message can't be deleted" in error or "message cannot be deleted" in error:
                    state, problem = "retained_forbidden", "telegram запретил удаление"
                else:
                    await self.failed(report.id, exc)
                    raise
            except TelegramForbiddenError:
                state, problem = "retained_forbidden", "telegram запретил удаление"
            except Exception as exc:
                await self.failed(report.id, exc)
                raise
            async with self.db.sessions.begin() as s:
                row = await s.get(CheckReport, report.id, with_for_update=True)
                row.delete_state, row.problem = state, problem
            return True

    async def failed(self, report_id, exc):
        async with self.db.sessions.begin() as s:
            report = await s.get(CheckReport, report_id)
            report.delete_state, report.problem = "failed", type(exc).__name__

    async def recover(self):
        # Jobs persist across restarts. Only interrupted network sends require reconciliation.
        async with self.db.sessions.begin() as s:
            await s.execute(
                update(CheckReport)
                .where(CheckReport.state == "sending")
                .values(
                    state="uncertain",
                    problem="рестарт во время отправки; нужна сверка чата",
                )
            )
