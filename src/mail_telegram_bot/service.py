import asyncio
import tempfile
from pathlib import Path
from urllib.parse import urlsplit

from sqlalchemy import func, select, text
from sqlalchemy.dialects.postgresql import insert

from .actions import Actions
from .db import (
    Account,
    Action,
    Bulk,
    BulkItem,
    Callback,
    Job,
    Message,
    Part,
    SenderRule,
    Setting,
    Trust,
    enqueue,
    lock_message,
    now,
    record_decision,
    uid,
)
from .delivery import Delivery
from .domain import Mail
from .finance import Finances
from .finance_reports import MonthlyReports
from .provider import ProviderError
from .reports import Reports
from .sync import Synchronizer
from .telegram import chunks
from .triage import Triage
from .unsubscribe import UnsubscribeBlocked, safe_post, target_url, verify_dkim


class Service:
    def __init__(self, db, provider, telegram, engine, config):
        self.db, self.provider, self.telegram, self.engine, self.config = (
            db,
            provider,
            telegram,
            engine,
            config,
        )
        self.actions = Actions(db, provider, engine)
        self.sync = Synchronizer(db, provider)
        self.delivery = Delivery(db, provider, telegram, engine, config)
        self.triage = Triage(self)
        self.reports = Reports(self)
        self.finance = Finances(self)
        self.monthly = MonthlyReports(self)

    async def fetch(self, job):
        async with self.db.sessions() as s:
            message = await s.get(Message, job.payload["message_id"])
            provider_id = message.provider_id
            account = await s.get(Account, 1)
            start = account.start_ms
        async with self.db.sessions.begin() as s:
            await lock_message(s, message.id)
            mail = await self.provider.get(provider_id)
            message = await s.get(Message, message.id, with_for_update=True)
            first_fetch = message.processing == "pending"
            message.sender, message.received_ms = mail.sender, mail.received_ms
            message.labels, message.history_id = mail.labels, mail.history_id
            if first_fetch:
                message.original_labels = mail.labels
            if (
                not mail.incoming
                or start is not None
                and mail.received_source == "internalDate"
                and mail.received_ms < start
            ) and not job.payload.get("force"):
                message.processing, message.delivery = "excluded", "not_required"
                return True
            message.content_cipher = self.db.encrypt(mail.to_dict())
            await self.finance.capture(s, mail)
            message.processing, message.problem = "loaded", "; ".join(mail.problems) or None
            kind = "deliver" if job.payload.get("force") else "process"
            await enqueue(
                s,
                kind + ":" + uid(),
                "delivery" if kind == "deliver" else "process",
                kind,
                {"message_id": message.id, "force": job.payload.get("force", False)},
                message.run_id,
            )
        return True

    async def process(self, job):
        if (await self.db.settings())["paused"]:
            return False
        async with self.db.sessions.begin() as s:
            await lock_message(s, job.payload["message_id"])
            message = await s.get(Message, job.payload["message_id"], with_for_update=True)
            if message.started or message.resolved or message.triage_state != "open":
                return True
            mail = Mail.from_dict(self.db.decrypt(message.content_cipher))
            rule = await s.scalar(
                select(SenderRule).where(SenderRule.sender == mail.sender, SenderRule.account_id == 1)
            )
            decision = await asyncio.to_thread(self.engine.decide, mail, rule.as_rule() if rule else None)
            record_decision(s, message, decision)
            settings = (await s.get(Setting, 1)).value
            if decision.deliver or settings["mode"] == "review":
                message.processing = "review" if settings["mode"] == "review" else "shown"
                await enqueue(
                    s, "deliver:" + uid(), "delivery", "deliver", {"message_id": message.id}, message.run_id
                )
            elif "TRASH" in mail.labels:
                message.processing, message.delivery = "already_trash", "not_required"
            elif decision.action == "SPAM":
                message.processing, message.delivery = "spam", "not_required"
            else:
                message.delivery = "not_required"
                await enqueue(
                    s,
                    "auto:" + job.id,
                    "actions",
                    "action",
                    {
                        "message_id": message.id,
                        "kind": decision.action,
                        "automatic": True,
                        "decision": decision.to_dict(),
                    },
                    message.run_id,
                )
        return True

    async def deliver(self, job):
        return await self.delivery.plan(
            job.payload["message_id"],
            force=job.payload.get("force", False),
            generation=job.payload.get("generation"),
        )

    async def parts(self, job):
        result = await self.delivery.part(job.payload["message_id"], generation=job.payload.get("generation"))
        if result:
            async with self.db.sessions.begin() as s:
                await enqueue(s, "refresh:" + uid(), "notice", "refresh", job.payload)
        return result

    async def refresh(self, job):
        await self.delivery.refresh_card(job.payload["message_id"])
        return True

    async def menu(self, job):
        from aiogram.exceptions import TelegramBadRequest

        async with self.db.engine.begin() as conn:
            await conn.execute(text("select pg_advisory_xact_lock(hashtextextended('ui-menu',0))"))
            settings = await self.db.settings()
            mid = (
                settings.get("menu_message_id")
                if settings.get("menu_chat_id") == self.config.owner_chat_id
                else None
            )
            if mid:
                try:
                    await self.telegram.edit(mid, job.payload["text"], job.payload.get("rows") or [])
                    return True
                except TelegramBadRequest as exc:
                    if "message to edit not found" not in str(exc).lower():
                        raise
            mid = await self.telegram.text(job.payload["text"], rows=job.payload.get("rows"))
            async with self.db.sessions.begin() as s:
                setting = await s.get(Setting, 1, with_for_update=True)
                setting.value = {
                    **setting.value,
                    "menu_message_id": int(mid),
                    "menu_chat_id": self.config.owner_chat_id,
                }
        return True

    async def repair_keyboard(self, job):
        async with self.db.engine.begin() as conn:
            await conn.execute(
                text("select pg_advisory_xact_lock(hashtextextended(:key,0))"),
                {"key": "card-edit:" + job.payload["message_id"]},
            )
            return await self._repair_keyboard(job)

    async def _repair_keyboard(self, job):
        from aiogram.exceptions import TelegramBadRequest

        from .delivery import card_buttons

        async with self.db.sessions.begin() as s:
            message = await s.get(Message, job.payload["message_id"], with_for_update=True)
            if message.triage_state != "open":
                return True
            rows = await card_buttons(s, message)
            parts = (
                await s.scalars(
                    select(Part).where(
                        Part.message_id == message.id,
                        Part.generation == message.generation,
                        Part.kind.in_(["rich", "card", "retired_card", "retired_rich"]),
                        Part.state == "sent",
                    )
                )
            ).all()
        for part in parts:
            if part.telegram_chat_id == self.config.owner_chat_id:
                try:
                    sent = await self.telegram.markup(part.telegram_id, rows)
                except TelegramBadRequest as exc:
                    if "message to edit not found" in str(exc).lower():
                        continue
                    raise
                if getattr(sent, "date", None):
                    async with self.db.sessions.begin() as s:
                        (await s.get(Part, part.id)).telegram_date = sent.date
        return True

    async def action(self, job):
        automatic = job.payload.get("automatic", False)
        if not automatic:
            return await self.triage.perform(job)
        message_id = job.payload["message_id"]
        if automatic:
            async with self.db.sessions() as s:
                message = await s.get(Message, message_id)
                existing = await s.scalar(select(Action).where(Action.key == job.key))
                if (message.resolved or message.triage_state != "open") and not existing:
                    return True
                if not existing:
                    mail = await self.provider.get(message.provider_id)
                    rule = await s.scalar(
                        select(SenderRule).where(SenderRule.sender == mail.sender, SenderRule.account_id == 1)
                    )
                    current_decision = await asyncio.to_thread(
                        self.engine.decide, mail, rule.as_rule() if rule else None
                    )
                    if "TRASH" in mail.labels or not mail.incoming:
                        return True
                    if current_decision.action != job.payload["kind"] or current_decision.deliver:
                        async with self.db.sessions.begin() as other:
                            row = await other.get(Message, message_id, with_for_update=True)
                            row.content_cipher = self.db.encrypt(mail.to_dict())
                            await enqueue(
                                other,
                                "reevaluate:" + uid(),
                                "process",
                                "process",
                                {"message_id": message_id},
                                job.run_id,
                            )
                        return True
        result = await self.actions.perform(
            message_id,
            job.payload["kind"],
            job.key,
            automatic,
            job.payload.get("revision"),
            rule_guard=automatic and bool(job.payload.get("decision")),
        )
        if result == "paused":
            return False
        async with self.db.sessions.begin() as s:
            if result == "superseded":
                await enqueue(
                    s, "superseded:" + job.id, "process", "process", {"message_id": message_id}, job.run_id
                )
                return True
            await enqueue(s, "refresh:" + job.id, "notice", "refresh", {"message_id": message_id})
            if automatic and result == "done" and job.payload.get("decision", {}).get("unsubscribe"):
                await enqueue(
                    s,
                    "unsubscribe:" + message_id,
                    "unsubscribe",
                    "unsubscribe",
                    {"message_id": message_id},
                    job.run_id,
                )
        return True

    async def unsubscribe(self, job):
        settings = await self.db.settings()
        if settings["paused"]:
            return False
        if settings["mode"] != "live":
            return True
        async with self.db.sessions.begin() as s:
            message = await s.get(Message, job.payload["message_id"], with_for_update=True)
            if message.content_cipher:
                mail = Mail.from_dict(self.db.decrypt(message.content_cipher))
            else:
                mail = await self.provider.get(message.provider_id)
                message.content_cipher = self.db.encrypt(mail.to_dict())
            if not message.decision.get("unsubscribe"):
                return True
            try:
                url = target_url(mail)
            except (UnsubscribeBlocked, ValueError):
                message.unsubscribe = "автоматическая отписка недоступна"
                return True
            domain = urlsplit(url).hostname.lower()
            trust = await s.scalar(
                select(Trust)
                .where(
                    Trust.sender == mail.sender,
                    Trust.list_id == mail.header("list-id"),
                    Trust.domain == domain,
                    Trust.account_id == 1,
                )
                .with_for_update()
            )
            if not trust:
                trust = Trust(
                    id=uid(),
                    sender=mail.sender,
                    list_id=mail.header("list-id"),
                    domain=domain,
                    message_id=message.id,
                )
                s.add(trust)
                await s.flush()
            if not trust.enabled:
                message.unsubscribe = "нужна настройка доверия к рассылке"
                return True
            if trust.last_sent or trust.attempts >= 3:
                message.unsubscribe = "ранее обработано: " + trust.status
                return True
            # An ambiguous timeout consumes one attempt; no unbounded repeated POST per message.
            trust.attempts += 1
            trust_id, provider_id = trust.id, message.provider_id
        self.config.temp_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        with tempfile.TemporaryDirectory(dir=self.config.temp_dir, prefix="mailbot-") as folder:
            path = Path(folder) / "signed.eml"
            await self.provider.raw(provider_id, path)
            if path.stat().st_size > 32 * 1024 * 1024:
                verified = False
            else:
                verified = await asyncio.to_thread(verify_dkim, path.read_bytes())
            if not verified:
                status = "автоматическая отписка недоступна: подпись dkim не подтверждена"
            else:
                async with self.db.sessions.begin() as s:
                    trust = await s.get(Trust, trust_id, with_for_update=True)
                    settings = (await s.get(Setting, 1)).value
                    rule = await s.scalar(
                        select(SenderRule).where(SenderRule.sender == mail.sender, SenderRule.account_id == 1)
                    )
                    current_decision = await asyncio.to_thread(
                        self.engine.decide, mail, rule.as_rule() if rule else None
                    )
                    still_allowed = current_decision.unsubscribe
                    if (
                        not trust.enabled
                        or not still_allowed
                        or settings["paused"]
                        or settings["mode"] != "live"
                    ):
                        status = "отписка остановлена: разрешение или режим изменились"
                    else:
                        try:
                            status = await safe_post(url)
                        except (TimeoutError, UnsubscribeBlocked, OSError):
                            status = (
                                "автоматическая отписка недоступна: сетевая проверка или запрос не завершены"
                            )
        async with self.db.sessions.begin() as s:
            trust = await s.get(Trust, trust_id, with_for_update=True)
            trust.status = status
            if status == "запрос отписки отправлен":
                trust.last_sent = now()
            message = await s.get(Message, job.payload["message_id"], with_for_update=True)
            message.unsubscribe = status
        return True

    async def notice(self, job):
        if job.key.startswith("summary:") and job.run_id:
            return await self.reports.send(job)
        parts = chunks(job.payload["text"], self.config.telegram_text_limit)
        index = job.payload.get("notice_index", 0)
        if index >= len(parts):
            return True
        await self.telegram.text(
            parts[index],
            rows=job.payload.get("rows") if index == len(parts) - 1 else None,
            reply=job.payload.get("reply"),
        )
        async with self.db.sessions.begin() as s:
            row = await s.get(Job, job.id, with_for_update=True)
            if row:
                row.payload = {**row.payload, "notice_index": index + 1}
        return index + 1 == len(parts)

    async def bulk_scan(self, job):
        async with self.db.sessions() as s:
            bulk = await s.get(Bulk, job.payload["bulk_id"])
            sender, token, before = bulk.sender, bulk.page_token, bulk.before_ms
        page = await self.provider.list_messages(
            f"from:({sender}) before:{before // 1000 + 1} -in:sent -in:drafts -in:trash", token
        )
        # Gmail search can be broader than exact From; check every returned message.
        matching = []
        for item in page.get("messages", []):
            try:
                mail = await self.provider.get(item["id"])
                if (
                    mail.sender == sender
                    and mail.incoming
                    and "TRASH" not in mail.labels
                    and mail.received_ms <= before
                ):
                    matching.append(mail.provider_id)
            except ProviderError as exc:
                if exc.status != 404:
                    raise
        async with self.db.sessions.begin() as s:
            bulk = await s.get(Bulk, job.payload["bulk_id"], with_for_update=True)
            for provider_id in matching:
                await s.execute(
                    insert(BulkItem)
                    .values(id=uid(), bulk_id=bulk.id, provider_id=provider_id)
                    .on_conflict_do_nothing(index_elements=["bulk_id", "provider_id"])
                )
            bulk.count = await s.scalar(
                select(func.count()).select_from(BulkItem).where(BulkItem.bulk_id == bulk.id)
            )
            bulk.page_token = page.get("nextPageToken")
            if bulk.page_token:
                return False
            bulk.state = "preview"
            cb = Callback(id=uid(), command="bulk_confirm", payload={"bulk_id": bulk.id})
            s.add(cb)
            back = Callback(id=uid(), command="menu")
            s.add(back)
            await enqueue(
                s,
                "bulk-preview:" + bulk.id,
                "notice",
                "notice",
                {
                    "text": f"адрес: {sender}\nобласть: вся ранее полученная входящая почта до {before}; без sent, drafts, trash"
                    f"\nточных совпадений: {bulk.count}\nдействие: {bulk.action}\nнабор message_id зафиксирован",
                    "rows": [[("применить к найденным", cb.id)], [("назад", back.id), ("меню", back.id)]],
                },
            )
        return True

    async def bulk_apply(self, job):
        if (await self.db.settings())["paused"]:
            return False
        async with self.db.sessions() as s:
            bulk = await s.get(Bulk, job.payload["bulk_id"])
            item = await s.scalar(
                select(BulkItem).where(BulkItem.bulk_id == bulk.id, BulkItem.state == "pending").limit(1)
            )
            if not item:
                async with self.db.sessions.begin() as other:
                    row = await other.get(Bulk, bulk.id)
                    row.state = "complete"
                    await enqueue(
                        other,
                        "bulk-done:" + bulk.id,
                        "notice",
                        "notice",
                        {"text": "обработка зафиксированного набора завершена"},
                    )
                return True
        try:
            mail = await self.provider.get(item.provider_id)
        except ProviderError as exc:
            if exc.status != 404:
                raise
            async with self.db.sessions.begin() as s:
                row = await s.get(BulkItem, item.id)
                row.state, row.problem = "unavailable", "письмо недоступно"
            return False
        async with self.db.sessions.begin() as s:
            row = await s.get(BulkItem, item.id, with_for_update=True)
            if not mail.incoming or mail.sender != bulk.sender or "TRASH" in mail.labels:
                row.state = "excluded"
                return False
            message = await s.scalar(
                select(Message).where(Message.account_id == 1, Message.provider_id == mail.provider_id)
            )
            if not message:
                message = Message(
                    id=uid(),
                    provider_id=mail.provider_id,
                    sender=mail.sender,
                    labels=mail.labels,
                    original_labels=mail.labels,
                    history_id=mail.history_id,
                    received_ms=mail.received_ms,
                    content_cipher=self.db.encrypt(mail.to_dict()),
                    processing="bulk",
                    delivery="not_required",
                )
                s.add(message)
                await s.flush()
            message_id = message.id
        result = await self.actions.perform(message_id, bulk.action, "bulk:" + item.id, automatic=True)
        if result == "paused":
            return False
        async with self.db.sessions.begin() as s:
            row = await s.get(BulkItem, item.id)
            row.state = result
        return False
