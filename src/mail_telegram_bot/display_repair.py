"""Idempotent in-place repairs of proven, open deliveries. No sending or GPT calls."""

import re

from sqlalchemy import select, text

from .cards import TEXT_BUDGET
from .db import Message, Part, Presentation, enqueue
from .display import (
    DISPLAY_VERSION,
    FILLERS,
    body_text,
    normalize_blocks,
    normalize_text,
    rich_body,
    rich_plain,
)
from .domain import Mail
from .presentation import fallback


def excessive(value):
    return bool(
        re.search(r"(?:\n[ \t\r\u00a0" + FILLERS + r"]*){3,}", value)
        or re.search(r"[" + FILLERS + r"][\s" + FILLERS + r"]{8,}", value)
        or value.startswith("\n\n")
    )


def block_text(content):
    return (
        "\n".join(rich_plain(b.get("text", "")) for b in content.get("rendered", content.get("blocks", [])))
        if "text" not in content
        else content["text"]
    )


class DisplayRepair:
    def __init__(self, service):
        self.service, self.db = service, service.db

    async def schedule(self):
        async with self.db.sessions.begin() as s:
            parts = await s.scalars(
                select(Part)
                .join(Message)
                .where(
                    Message.triage_state == "open",
                    Part.generation == Message.generation,
                    Part.kind.in_(["rich", "card", "text"]),
                    Part.state == "sent",
                    Part.telegram_id.is_not(None),
                    Part.telegram_chat_id == self.service.config.owner_chat_id,
                    Part.content_cipher != "",
                )
            )
            for part in parts:
                content = self.db.decrypt(part.content_cipher)
                marker = content.get("display_repair", {})
                if (excessive(block_text(content)) or marker) and (
                    marker.get("state") != "done" or marker.get("version") != DISPLAY_VERSION
                ):
                    await enqueue(
                        s,
                        f"display-repair:{DISPLAY_VERSION}:{part.id}",
                        "notice",
                        "display_repair",
                        {"message_id": part.message_id, "part_id": part.id, "generation": part.generation},
                        automatic=False,
                    )

    async def repair(self, job):
        mid = job.payload["message_id"]
        async with self.db.engine.begin() as conn:
            for prefix in ("triage:", "card-edit:"):
                if not await conn.scalar(
                    text("select pg_try_advisory_xact_lock(hashtextextended(:key,0))"), {"key": prefix + mid}
                ):
                    return False
            async with self.db.sessions() as s:
                message, part = await s.get(Message, mid), await s.get(Part, job.payload["part_id"])
                if (
                    not part
                    or part.message_id != mid
                    or message.triage_state != "open"
                    or part.generation != message.generation
                ):
                    return True
                if (
                    part.telegram_chat_id != self.service.config.owner_chat_id
                    or not part.content_cipher
                    or part.state != "sent"
                ):
                    return True
                content = self.db.decrypt(part.content_cipher)
                marker = content.get("display_repair", {})
                if marker.get("state") == "done" and marker.get("version") == DISPLAY_VERSION:
                    return True
                before = block_text(content)
                if not excessive(before) and not marker:
                    return True
                mail = (
                    Mail.from_dict(self.db.decrypt(message.content_cipher))
                    if message.content_cipher
                    else None
                )
                cache = await s.scalar(
                    select(Presentation)
                    .where(Presentation.message_id == mid)
                    .order_by(Presentation.created.desc())
                    .limit(1)
                )
                prepared = (
                    self.db.decrypt(cache.content_cipher)
                    if cache and cache.content_cipher
                    else fallback(mail)
                    if mail
                    else None
                )
            if (
                mail
                and mail.html_present
                and (mail.display_text is None or marker.get("version", 0) < DISPLAY_VERSION)
            ):
                # The stored source is authoritative. Refresh only its display rendition.
                source = await self.service.provider.get(message.provider_id)
                if source.text == mail.text and source.sender == mail.sender:
                    mail.display_text, mail.display_protected = source.display_text, source.display_protected
                    mail.display_links = source.display_links
            if part.kind == "rich":
                blocks = content.get("rendered")
                if blocks is None:
                    raise ValueError("не сохранены файлы rich-карточки; дубликат не отправлен")
                blocks = normalize_blocks(blocks)
                if mail and prepared:
                    heading = next(
                        (i for i, b in enumerate(blocks) if rich_plain(b.get("text", "")) == "Текст письма"),
                        None,
                    )
                    end = next(
                        (
                            i
                            for i, b in enumerate(blocks)
                            if heading is not None and i > heading and b["type"] in {"footer", "document"}
                        ),
                        None,
                    )
                    if heading is not None and end is not None and part.position == 0:
                        body = body_text(mail, prepared)
                        if len(body.encode()) < TEXT_BUDGET - 6000:
                            blocks[heading + 1 : end] = rich_body(
                                body, mail.display_protected, mail.display_links
                            ) or [
                                {"type": "paragraph", "text": "[текст отсутствует; см. вложения и оригинал]"}
                            ]
                content["rendered"] = normalize_blocks(blocks)
                content["blocks"] = [b for b in content["rendered"] if b["type"] != "document"]
            else:
                content["text"] = normalize_text(content["text"])
            content["display_repair"] = {
                "version": DISPLAY_VERSION,
                "state": "prepared",
                "before_lines": content.get("display_repair", {}).get(
                    "before_lines", len(before.splitlines())
                ),
                "after_lines": len(block_text(content).splitlines()),
                "telegram_id": part.telegram_id,
            }
            async with self.db.sessions.begin() as s:
                (await s.get(Part, part.id)).content_cipher = self.db.encrypt(content)
                if mail:
                    (await s.get(Message, mid)).content_cipher = self.db.encrypt(mail.to_dict())
            if part.kind in {"rich", "card"}:
                await self.service.delivery._refresh_card(mid)
            else:
                await self.service.telegram.edit(part.telegram_id, content["text"], [])
            async with self.db.sessions.begin() as s:
                row = await s.get(Part, part.id, with_for_update=True)
                content["display_repair"]["state"] = "done"
                row.content_cipher = self.db.encrypt(content)
        return True
