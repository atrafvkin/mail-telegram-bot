import asyncio
import time
from copy import deepcopy
from pathlib import Path

from aiogram import Bot
from aiogram.types import (
    FSInputFile,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    InputMediaDocument,
    InputRichBlockDocument,
    InputRichMessage,
    LinkPreviewOptions,
    ReplyParameters,
)


def authorized(update: dict, owner_user_id: int, owner_chat_id: int) -> bool:
    event = update.get("callback_query") or update.get("message")
    if not event:
        return False
    message = event.get("message", {}) if update.get("callback_query") else event
    chat = message.get("chat", {})
    return (
        event.get("from", {}).get("id") == owner_user_id
        and chat.get("id") == owner_chat_id
        and chat.get("type") == "private"
    )


def keyboard(rows):
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text=label, callback_data=token) for label, token in row] for row in rows
        ]
    )


def chunks(text: str, limit: int):
    # UTF-16 budget also accommodates emoji without exceeding Telegram limits.
    output, current, size = [], [], 0
    for char in text:
        width = 2 if ord(char) > 0xFFFF else 1
        if size + width > limit:
            output.append("".join(current))
            current, size = [], 0
        current.append(char)
        size += width
    if current or not output:
        output.append("".join(current))
    return output


class Telegram:
    def __init__(self, token, chat_id):
        self.bot = Bot(token)
        self.chat_id = chat_id
        self.throttle = asyncio.Lock()
        self.next_send = 0.0

    async def paced(self, fn, **kwargs):
        # Reserve a send slot only; a long upload does not hold the lock used by buttons.
        async with self.throttle:
            delay = max(0, self.next_send - time.monotonic())
            self.next_send = max(self.next_send, time.monotonic()) + 1.1
        if delay:
            await asyncio.sleep(delay)
        return await fn(**kwargs)

    async def text(self, text, rows=None, reply=None, silent=True):
        message = await self.paced(
            self.bot.send_message,
            chat_id=self.chat_id,
            text=text,
            reply_markup=keyboard(rows) if rows else None,
            reply_parameters=ReplyParameters(message_id=reply) if reply else None,
            link_preview_options=LinkPreviewOptions(is_disabled=True),
            disable_notification=silent,
        )
        return message.message_id

    async def document(self, path: Path, name: str, reply: int):
        message = await self.paced(
            self.bot.send_document,
            chat_id=self.chat_id,
            document=FSInputFile(path, filename=name),
            reply_parameters=ReplyParameters(message_id=reply),
            disable_notification=True,
        )
        return message.message_id

    async def edit(self, message_id, text, rows):
        from aiogram.exceptions import TelegramBadRequest

        try:
            await self.bot.edit_message_text(
                chat_id=self.chat_id,
                message_id=message_id,
                text=text,
                reply_markup=keyboard(rows),
                link_preview_options=LinkPreviewOptions(is_disabled=True),
            )
        except TelegramBadRequest as exc:
            if "message is not modified" not in str(exc):
                raise

    async def rich(self, blocks, files, rows, reply=None, silent=True):
        """Upload all documents in one multipart sendRichMessage; retain reusable file ids."""
        uploaded = [
            InputRichBlockDocument(document=InputMediaDocument(media=FSInputFile(path, filename=name)))
            for path, name in files
        ]
        message = await self.paced(
            self.bot.send_rich_message,
            chat_id=self.chat_id,
            rich_message=InputRichMessage(blocks=[*blocks, *uploaded], skip_entity_detection=True),
            reply_markup=keyboard(rows),
            reply_parameters=ReplyParameters(message_id=reply) if reply else None,
            disable_notification=silent,
        )
        documents = [b.document for b in message.rich_message.blocks if b.type == "document"]
        if len(documents) != len(files):
            raise RuntimeError("telegram не подтвердил все файлы rich message")
        reusable = deepcopy(blocks)
        reusable.extend(
            {"type": "document", "document": {"type": "document", "media": document.file_id}}
            for document in documents
        )
        return message.message_id, reusable

    async def edit_rich(self, message_id, blocks, rows):
        from aiogram.exceptions import TelegramBadRequest

        try:
            await self.bot.edit_message_text(
                chat_id=self.chat_id,
                message_id=message_id,
                rich_message=InputRichMessage(blocks=blocks, skip_entity_detection=True),
                reply_markup=keyboard(rows),
            )
        except TelegramBadRequest as exc:
            if "message is not modified" not in str(exc):
                raise

    async def close(self):
        await self.bot.session.close()
