import asyncio
import tempfile
from datetime import UTC, datetime
from pathlib import Path

from sqlalchemy import select

from .db import (
    Account,
    Callback,
    Message,
    Part,
    Run,
    SenderRule,
    Setting,
    enqueue,
    lock_message,
    lock_sender,
    record_decision,
    uid,
)
from .domain import Attachment, Mail, original_url
from .telegram import chunks

BUTTONS = [
    ("оставить", "KEEP"),
    ("архив", "ARCHIVE"),
    ("удалить", "TRASH"),
    ("всегда архивировать", "ALWAYS_ARCHIVE"),
    ("всегда удалять", "ALWAYS_TRASH"),
]


async def card_buttons(s, message):
    buttons = []
    for label, command in BUTTONS:
        cb = Callback(id=uid(), command=command, message_id=message.id, revision=message.revision)
        s.add(cb)
        buttons.append((label, cb.id))
    return [buttons[:3], buttons[3:]]


class Delivery:
    def __init__(self, db, provider, telegram, engine, config):
        self.db, self.provider, self.telegram, self.engine, self.config = (
            db,
            provider,
            telegram,
            engine,
            config,
        )

    async def plan(self, message_id, force=False):
        async with self.db.sessions.begin() as s:
            await lock_message(s, message_id)
            message = await s.get(Message, message_id, with_for_update=True)
            if message.started:
                return True
            if not message.content_cipher:
                await enqueue(
                    s, "reload:" + uid(), "fetch", "fetch", {"message_id": message_id, "force": force}
                )
                return True
            mail = Mail.from_dict(self.db.decrypt(message.content_cipher))
            await lock_sender(s, mail.sender)
            rule = await s.scalar(
                select(SenderRule).where(SenderRule.sender == mail.sender, SenderRule.account_id == 1)
            )
            decision = await asyncio.to_thread(self.engine.decide, mail, rule.as_rule() if rule else None)
            settings = (await s.get(Setting, 1)).value
            record_decision(s, message, decision)
            if not force and not decision.deliver and settings["mode"] == "live":
                if settings["paused"]:
                    return False
                await enqueue(
                    s,
                    "process-again:" + uid(),
                    "process",
                    "process",
                    {"message_id": message_id},
                    message.run_id,
                )
                return True
            account = await s.get(Account, 1)
            date = datetime.fromtimestamp(mail.received_ms / 1000, UTC).isoformat()
            url = original_url(account.email, mail.provider_id)
            metadata = (
                f"от: {mail.sender_name} <{mail.sender}>\nтема: {mail.subject}\nполучено: {date}\n"
                f"оригинал: {url}\nвложения: {len(mail.attachments)}\n"
            )
            metadata += "\n".join(f"{i + 1}. {a.name}: {a.size} байт" for i, a in enumerate(mail.attachments))
            if mail.problems:
                metadata += "\nнужна проверка: " + "; ".join(mail.problems)
            metadata += (
                f"\nрешение: {message.decision.get('action', 'SHOW')}, {message.decision.get('rule_id', '')}"
            )
            if settings["mode"] == "review":
                metadata += "\nрежим проверки: почта не изменяется"
            all_text = metadata + "\n\n" + (mail.text or "[текст отсутствует; см. вложения и оригинал]")
            text_parts = chunks(all_text, self.config.telegram_text_limit - 400)
            rows = await card_buttons(s, message)
            definitions = []
            for i, value in enumerate(text_parts):
                value = f"письмо {message.id} · часть {i + 1}/{len(text_parts)}\n" + value
                definitions.append(
                    (
                        f"text:{i}",
                        "card" if i == 0 else "text",
                        {"text": value, "rows": rows if i == 0 else None},
                    )
                )
            for part in mail.attachments:
                definitions.append(("file:" + part.key, "attachment", {"part": vars(part)}))
            if mail.html_present or mail.problems or mail.nested_mail:
                definitions.append(("original", "raw", {"name": "оригинал.eml"}))
            for i, (key, kind, content) in enumerate(definitions):
                s.add(
                    Part(
                        id=uid(),
                        message_id=message_id,
                        part_key=key,
                        kind=kind,
                        content_cipher=self.db.encrypt(content),
                        position=i,
                    )
                )
            message.started = True
            message.delivery = "sending"
            await enqueue(
                s,
                "parts:" + message_id + ":" + uid(),
                "delivery",
                "parts",
                {"message_id": message_id},
                message.run_id,
            )
        return True

    async def part(self, message_id):
        async with self.db.sessions.begin() as s:
            await lock_message(s, message_id)
            message = await s.get(Message, message_id, with_for_update=True)
            part = await s.scalar(
                select(Part)
                .where(Part.message_id == message_id, Part.state == "pending")
                .order_by(Part.position)
            )
            if part is None:
                parts = list((await s.scalars(select(Part).where(Part.message_id == message_id))).all())
                message.delivery = (
                    "complete" if parts and all(p.state == "sent" for p in parts) else "partial"
                )
                message.problem = None if message.delivery == "complete" else "не все части письма доставлены"
                if message.content_cipher:
                    mail = Mail.from_dict(self.db.decrypt(message.content_cipher))
                    if any("кодиров" in p or "mime" in p for p in mail.problems):
                        message.delivery = "partial"
                        message.problem = "разбор неполный; доступен исходный файл письма"
                return True
            content = self.db.decrypt(part.content_cipher)
            if part.kind == "card":
                # Durable flag ensures one sound per check, including retries after a crash.
                silent = True
                if message.run_id:
                    run = await s.get(Run, message.run_id, with_for_update=True)
                    silent = run.notified
                    run.notified = True
                part_id, provider_id, card_id = part.id, message.provider_id, message.card_id
            else:
                silent = True
                part_id, provider_id, card_id = part.id, message.provider_id, message.card_id
            kind = part.kind
        try:
            if kind in {"card", "text"}:
                telegram_id = await self.telegram.text(
                    content["text"] + ("\nдоставка: отправляется" if kind == "card" else ""),
                    rows=content.get("rows"),
                    reply=card_id if kind == "text" else None,
                    silent=silent,
                )
            else:
                attachment = Attachment(**content["part"]) if kind == "attachment" else None
                if attachment and attachment.size > self.config.telegram_document_limit:
                    await self.block(
                        part_id, f"{attachment.name}: {attachment.size} байт; превышен лимит telegram"
                    )
                    return False
                self.config.temp_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
                with tempfile.TemporaryDirectory(dir=self.config.temp_dir, prefix="mailbot-") as folder:
                    path = Path(folder) / "payload"
                    if attachment:
                        await self.provider.attachment(provider_id, attachment, path)
                        name = attachment.name
                    else:
                        await self.provider.raw(provider_id, path)
                        name = content["name"]
                    if path.stat().st_size > self.config.telegram_document_limit:
                        await self.block(
                            part_id, f"{name}: {path.stat().st_size} байт; превышен лимит telegram"
                        )
                        return False
                    telegram_id = await self.telegram.document(path, name, card_id)
        except Exception:
            async with self.db.sessions.begin() as s:
                message = await s.get(Message, message_id, with_for_update=True)
                message.delivery = "partial"
                message.problem = "передача части не завершена; ожидается повтор"
                await enqueue(
                    s,
                    "partial-refresh:" + uid(),
                    "notice",
                    "refresh",
                    {"message_id": message_id},
                )
            raise
        async with self.db.sessions.begin() as s:
            part = await s.get(Part, part_id, with_for_update=True)
            part.telegram_id, part.state = telegram_id, "sent"
            message = await s.get(Message, message_id, with_for_update=True)
            if kind == "card":
                message.card_id = telegram_id
        return False

    async def block(self, part_id, reason):
        async with self.db.sessions.begin() as s:
            part = await s.get(Part, part_id, with_for_update=True)
            part.state, part.problem = "blocked", reason
            message = await s.get(Message, part.message_id, with_for_update=True)
            message.delivery = "partial"
            account = await s.get(Account, 1)
            text = f"доставлено частично: вложение недоступно через бота\n{reason}\n{original_url(account.email, message.provider_id)}"
            await enqueue(
                s, "warning:" + part_id, "notice", "notice", {"text": text, "reply": message.card_id}
            )

    async def refresh_card(self, message_id):
        async with self.db.sessions.begin() as s:
            message = await s.get(Message, message_id)
            if not message.card_id:
                return
            part = await s.scalar(select(Part).where(Part.message_id == message_id, Part.kind == "card"))
            if not part or not part.content_cipher:
                return
            content = self.db.decrypt(part.content_cipher)
            rows = await card_buttons(s, message)
            status = f"\nдоставка: {message.delivery}; обработка: {message.processing}\nметки: {', '.join(message.labels)}"
            if message.problem:
                status += "\n" + message.problem
            card_id = message.card_id
        # Original card content is preserved; only the footer and callback revision change.
        await self.telegram.edit(card_id, content["text"] + status[:300], rows)
