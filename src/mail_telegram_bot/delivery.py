import asyncio
import tempfile
from pathlib import Path

from aiogram.exceptions import TelegramBadRequest, TelegramRetryAfter
from sqlalchemy import select, text

from .cards import CARD_VERSION, definitions, status_text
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
from .display import normalize_blocks, normalize_text
from .domain import Attachment, Mail, original_url
from .presentation import Presenter, source_hash
from .triage import sent_part

BUTTONS = [
    ("Оставить", "KEEP"),
    ("Архив", "ARCHIVE"),
    ("Удалить", "TRASH"),
    ("Всегда архивировать", "ALWAYS_ARCHIVE"),
    ("Всегда удалять", "ALWAYS_TRASH"),
]


async def card_buttons(s, message):
    buttons = []
    for label, command in BUTTONS:
        cb = Callback(id=uid(), command=command, message_id=message.id, revision=message.revision)
        s.add(cb)
        buttons.append((label, cb.id))
    rows = [buttons[:3], buttons[3:]]
    if message.pending_rule:
        action = message.pending_rule["action"]
        cb = Callback(
            id=uid(),
            command="set_rule",
            message_id=message.id,
            revision=message.revision,
            payload={"action": action, "confirmation": message.pending_rule["token"]},
        )
        cancel = Callback(id=uid(), command="cancel_rule", message_id=message.id, revision=message.revision)
        s.add_all([cb, cancel])
        rows.append([("подтвердить сохранение правила", cb.id), ("отмена правила", cancel.id)])
    if message.triage_state == "processing" or (message.problem or "").startswith("задача action"):
        retry = Callback(id=uid(), command="retry")
        history = Callback(id=uid(), command="actions")
        s.add_all([retry, history])
        recovery = [[("повторить незавершённое", retry.id), ("последние действия", history.id)]]
        return recovery if message.triage_state == "processing" else rows + recovery
    return rows


class Delivery:
    def __init__(self, db, provider, telegram, engine, config):
        self.db, self.provider, self.telegram, self.engine, self.config = (
            db,
            provider,
            telegram,
            engine,
            config,
        )

        self.presenter = Presenter(db, config)

    async def plan(self, message_id, force=False, generation=None):
        # Decide before disclosure, release row locks while waiting for the model.
        async with self.db.sessions.begin() as s:
            await lock_message(s, message_id)
            message = await s.get(Message, message_id, with_for_update=True)
            settings = (await s.get(Setting, 1)).value
            if message.triage_state != "open" or (
                generation is not None and generation != message.generation
            ):
                return True
            generation = message.generation
            if message.started or (message.resolved and not force):
                return True
            if settings["paused"]:
                return False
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
            if not force and not decision.deliver and settings["mode"] == "live":
                await enqueue(
                    s,
                    "process-again:" + uid(),
                    "process",
                    "process",
                    {"message_id": message_id},
                    message.run_id,
                )
                return True
        prepared = await self.presenter.prepare(message_id, mail)
        if prepared is None:
            return False
        return await self._plan(message_id, force, prepared, source_hash(mail), generation)

    async def _plan(self, message_id, force, prepared, digest, generation):
        async with self.db.sessions.begin() as s:
            await lock_message(s, message_id)
            message = await s.get(Message, message_id, with_for_update=True)
            if message.triage_state != "open" or generation != message.generation:
                return True
            if message.started or (message.resolved and not force):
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
            if settings["paused"] or source_hash(mail) != digest:
                return False
            record_decision(s, message, decision)
            if settings["mode"] == "review":
                message.processing = "review"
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
            rows = await card_buttons(s, message)
            parts = definitions(mail, message.id, rows, settings["mode"], prepared)
            message.card_type, message.card_version = "rich", CARD_VERSION
            message.card_chat_id = self.config.owner_chat_id
            for i, (key, kind, content) in enumerate(parts):
                s.add(
                    Part(
                        id=uid(),
                        message_id=message_id,
                        part_key=key + ":" + uid(),
                        kind=kind,
                        content_cipher=self.db.encrypt(content),
                        position=i,
                        generation=message.generation,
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

    async def part(self, message_id, generation=None):
        if (await self.db.settings())["paused"]:
            return False
        # A second worker must not send the same pending part during a slow upload.
        async with self.db.engine.begin() as connection:
            locked = await connection.scalar(
                text("select pg_try_advisory_xact_lock(hashtextextended(:key, 0))"),
                {"key": "delivery:" + message_id},
            )
            if not locked:
                return False
            async with self.db.sessions() as s:
                message = await s.get(Message, message_id)
                if message.triage_state != "open" or (
                    generation is not None and generation != message.generation
                ):
                    return True
                rich = message.card_type == "rich"
            return await self._rich_part(message_id) if rich else await self._legacy_part(message_id)

    async def uncertain(self, part_id):
        async with self.db.sessions.begin() as s:
            part = await s.get(Part, part_id, with_for_update=True)
            part.state = "uncertain"
            message = await s.get(Message, part.message_id, with_for_update=True)
            message.delivery = "uncertain"
            message.problem = (
                "telegram не подтвердил отправку; автоматический повтор остановлен во избежание дубля"
            )
            await enqueue(
                s,
                "uncertain:" + part.id,
                "notice",
                "notice",
                {
                    "text": f"письмо {message.id}: {message.problem}. нужна сверка сообщения в чате.",
                    "reply": message.card_id,
                },
            )

    async def _rich_part(self, message_id):
        async with self.db.sessions.begin() as s:
            message = await s.get(Message, message_id, with_for_update=True)
            parts = list(
                (
                    await s.scalars(
                        select(Part)
                        .where(Part.message_id == message_id, Part.kind.in_(["rich", "oversized"]))
                        .order_by(Part.position)
                    )
                ).all()
            )
            interrupted = next((p for p in parts if p.state in {"sending", "uncertain"}), None)
            if interrupted:
                part_id = interrupted.id
            else:
                pending = next((p for p in parts if p.state == "pending"), None)
                if not pending:
                    complete = bool(parts) and all(p.state == "sent" for p in parts)
                    message.delivery = "complete" if complete else "partial"
                    message.problem = (
                        None if complete else "не все файлы доставлены; подробности в предупреждении"
                    )
                    if message.content_cipher:
                        mail = Mail.from_dict(self.db.decrypt(message.content_cipher))
                        if any("кодиров" in p or "mime" in p for p in mail.problems):
                            message.delivery = "partial"
                            message.problem = "разбор неполный; доступен исходный файл письма"
                    return True
                part_id = pending.id
                content = self.db.decrypt(pending.content_cipher)
                provider_id, card_id, position = message.provider_id, message.card_id, pending.position
                silent = True
                if not card_id and message.run_id:
                    run = await s.get(Run, message.run_id, with_for_update=True)
                    silent, run.notified = run.notified, True
        if interrupted:
            await self.uncertain(part_id)
            return True
        self.config.temp_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        uploading = False
        try:
            with tempfile.TemporaryDirectory(dir=self.config.temp_dir, prefix="mailbot-") as folder:
                files, omitted = [], []
                for index, item in enumerate(content["files"]):
                    path = Path(folder) / str(index)
                    attachment = Attachment(**item["part"]) if item["kind"] == "attachment" else None
                    if attachment and attachment.size > self.config.telegram_document_limit:
                        omitted.append((index, item["name"]))
                        continue
                    if attachment:
                        await self.provider.attachment(provider_id, attachment, path)
                    elif item["kind"] == "raw":
                        await self.provider.raw(provider_id, path)
                    else:
                        path.write_text(item["text"], encoding="utf-8")
                    if path.stat().st_size > self.config.telegram_document_limit:
                        omitted.append((index, item["name"]))
                        continue
                    files.append((path, item["name"]))
                async with self.db.sessions.begin() as s:
                    part = await s.get(Part, part_id, with_for_update=True)
                    for index, name in omitted:
                        key = f"blocked:{part_id}:{index}"
                        existing = await s.scalar(
                            select(Part).where(Part.message_id == message_id, Part.part_key == key)
                        )
                        if not existing:
                            blocked = Part(
                                id=uid(),
                                message_id=message_id,
                                generation=pending.generation,
                                part_key=key,
                                kind="oversized",
                                content_cipher=self.db.encrypt(content["files"][index]),
                                position=10_000 + position * 50 + index,
                                state="blocked",
                                problem=f"{name}: превышен лимит telegram {self.config.telegram_document_limit} байт",
                            )
                            s.add(blocked)
                            await enqueue(
                                s,
                                "warning:" + blocked.id,
                                "notice",
                                "notice",
                                {
                                    "text": "доставлено частично: " + blocked.problem,
                                    "reply": card_id,
                                },
                            )
                    message = await s.get(Message, message_id)
                    if message.triage_state != "open" or part.generation != message.generation:
                        return True
                    part.state = "sending"
                blocks = list(content["blocks"])
                if omitted:
                    blocks.append(
                        {
                            "type": "paragraph",
                            "text": "доставлено частично: файлы сверх лимита не приложены; см. предупреждение",
                        }
                    )
                uploading = True
                telegram_id, rendered = await self.telegram.rich(
                    blocks, files, content["rows"], reply=card_id, silent=silent
                )
                # Persist response before releasing the send lock; refresh jobs only edit this id.
                async with self.db.sessions.begin() as s:
                    part = await s.get(Part, part_id, with_for_update=True)
                    part.telegram_id, part.state = telegram_id, "sent"
                    part.content_cipher = self.db.encrypt({**content, "rendered": rendered})
                    message = await s.get(Message, message_id, with_for_update=True)
                    if not message.card_id:
                        message.card_id = telegram_id
                    message.card_chat_id = self.config.owner_chat_id
                    await sent_part(s, message, part, telegram_id, self.config.owner_chat_id)
                return False
        except (TelegramBadRequest, TelegramRetryAfter):
            # An explicit rejection means no message was created; ordinary retries are safe.
            async with self.db.sessions.begin() as s:
                part = await s.get(Part, part_id, with_for_update=True)
                part.state = "pending"
            raise
        except Exception:
            if uploading:
                await self.uncertain(part_id)
                return True
            async with self.db.sessions.begin() as s:
                message = await s.get(Message, message_id, with_for_update=True)
                message.delivery, message.problem = (
                    "partial",
                    "подготовка файлов не завершена; ожидается повтор",
                )
            raise

    async def _legacy_part(self, message_id):
        async with self.db.sessions.begin() as s:
            await lock_message(s, message_id)
            message = await s.get(Message, message_id, with_for_update=True)
            uncertain = await s.scalar(
                select(Part)
                .where(Part.message_id == message_id, Part.state.in_(["sending", "uncertain"]))
                .limit(1)
            )
            if uncertain:
                uncertain.state, message.delivery = "uncertain", "uncertain"
                message.problem = (
                    "telegram не подтвердил отправку; автоматический повтор остановлен во избежание дубля"
                )
                await enqueue(
                    s,
                    "uncertain:" + uncertain.id,
                    "notice",
                    "notice",
                    {
                        "text": f"письмо {message.id}: {message.problem}",
                        "reply": message.card_id,
                    },
                )
                return True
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
        uploading = False
        try:
            if kind in {"card", "text"}:
                if not await self.mark_sending(part_id):
                    return True
                uploading = True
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
                    if not await self.mark_sending(part_id):
                        return True
                    uploading = True
                    telegram_id = await self.telegram.document(path, name, card_id)
        except (TelegramBadRequest, TelegramRetryAfter):
            async with self.db.sessions.begin() as s:
                part = await s.get(Part, part_id, with_for_update=True)
                part.state = "pending"
                message = await s.get(Message, message_id, with_for_update=True)
                message.delivery, message.problem = "partial", "передача части не завершена; ожидается повтор"
                await enqueue(s, "partial-refresh:" + uid(), "notice", "refresh", {"message_id": message_id})
            raise
        except Exception:
            if uploading:
                await self.uncertain(part_id)
                return True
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
                message.card_chat_id = self.config.owner_chat_id
            await sent_part(s, message, part, telegram_id, self.config.owner_chat_id)
        return False

    async def mark_sending(self, part_id):
        async with self.db.sessions.begin() as s:
            part = await s.get(Part, part_id, with_for_update=True)
            message = await s.get(Message, part.message_id)
            if message.triage_state != "open" or part.generation != message.generation:
                return False
            part.state = "sending"
            return True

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
        async with self.db.engine.begin() as connection:
            # Resolution and repair use the same order. Never resurrect a closing card.
            for prefix in ("triage:", "card-edit:"):
                await connection.execute(
                    text("select pg_advisory_xact_lock(hashtextextended(:key, 0))"),
                    {"key": prefix + message_id},
                )
            return await self._refresh_card(message_id)

    async def confirmation(self, payload, action=None):
        mid = payload["message_id"]
        async with self.db.engine.begin() as conn:
            for prefix in ("triage:", "card-edit:"):
                await conn.execute(
                    text("select pg_advisory_xact_lock(hashtextextended(:key,0))"), {"key": prefix + mid}
                )
            async with self.db.sessions.begin() as s:
                message = await s.get(Message, mid, with_for_update=True)
                if message.triage_state != "open" or message.revision != payload.get("revision"):
                    return True
                if not action:
                    message.pending_rule, message.operation_status = (
                        {},
                        "подтверждение правила отменено. правило не изменено.",
                    )
                elif not message.sender:
                    message.operation_status = "from неоднозначен: правило отправителя недоступно"
                else:
                    message.pending_rule = {"action": action, "token": uid()}
                    mode = (await s.get(Setting, 1)).value["mode"]
                    verb = "архивировать" if action == "ARCHIVE" else "перемещать в корзину"
                    message.operation_status = (
                        f"подтвердите правило: {verb} письма точного адреса {message.sender}. "
                        "оно применится к этому и следующим новым письмам, включая коды и вложения. "
                        "старая почта не обрабатывается, отписка выключена. правило пока не сохранено. "
                        + (
                            "режим проверки: после подтверждения правило сохранится, действие с письмом будет симулировано; gmail не изменится."
                            if mode == "review"
                            else "после подтверждения действие будет выполнено в gmail."
                        )
                    )
            await self._refresh_card(mid)
        return True

    async def _refresh_card(self, message_id):
        async with self.db.sessions.begin() as s:
            await lock_message(s, message_id)
            message = await s.get(Message, message_id)
            if not message.card_id or message.triage_state not in {"open", "processing"}:
                return
            if message.card_chat_id not in {None, self.config.owner_chat_id}:
                raise ValueError("карточка принадлежит другому чату")
            if message.card_type == "rich":
                parts = list(
                    (
                        await s.scalars(
                            select(Part)
                            .where(
                                Part.message_id == message_id,
                                Part.kind == "rich",
                                Part.state == "sent",
                                Part.generation == message.generation,
                            )
                            .order_by(Part.position)
                        )
                    ).all()
                )
                rows = await card_buttons(s, message)
                if any(not p.content_cipher for p in parts):
                    await self.recovery(s, message)
                    return
                edits = [(p.telegram_id, self.db.decrypt(p.content_cipher).get("rendered")) for p in parts]
                status = status_text(message)
                # Persist callbacks first, so an immediate click can resolve them.
                card_id = message.card_id
            else:
                edits = None
        if edits is not None:
            for telegram_id, blocks in edits:
                if blocks is None:
                    raise ValueError("не сохранена структура rich-карточки")
                if "режим проверки: почта не изменена" in status:
                    blocks = [
                        b
                        for b in blocks
                        if b != {"type": "footer", "text": "режим проверки: почта не изменяется"}
                    ]
                await self.telegram.edit_rich(
                    telegram_id, [*normalize_blocks(blocks), {"type": "footer", "text": status}], rows
                )
            return
        async with self.db.sessions.begin() as s:
            message = await s.get(Message, message_id)
            part = await s.scalar(select(Part).where(Part.message_id == message_id, Part.kind == "card"))
            if not part or not part.content_cipher:
                await self.recovery(s, message)
                return
            content = self.db.decrypt(part.content_cipher)
            rows = await card_buttons(s, message)
            status = "\n" + status_text(message)
            card_id = message.card_id
        # Original card content is preserved; only the footer and callback revision change.
        await self.telegram.edit(card_id, normalize_text(content["text"]) + status[:1100], rows)

    async def recovery(self, s, message):
        cb = Callback(id=uid(), command="view", payload={"message_id": message.id})
        s.add(cb)
        await enqueue(
            s,
            "expired-card:" + message.id + ":" + str(message.revision),
            "notice",
            "notice",
            {
                "text": f"карточка письма {message.id} устарела: текст удалён по сроку хранения. кнопка восстановит только это письмо.",
                "reply": message.card_id,
                "rows": [[("получить актуальную карточку", cb.id)]],
            },
        )
