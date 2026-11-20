"""Run-local processing counts and freshly verified current KEEP decisions."""

import asyncio
from zoneinfo import ZoneInfo

from sqlalchemy import select

from .db import Message, Resolution, now
from .provider import ProviderError

MONTHS = (
    "января",
    "февраля",
    "марта",
    "апреля",
    "мая",
    "июня",
    "июля",
    "августа",
    "сентября",
    "октября",
    "ноября",
    "декабря",
)


async def kept_inbox(s, provider):
    query = (
        select(Message.provider_id, Resolution.id)
        .join(Resolution, Message.resolution_id == Resolution.id)
        .where(
            Message.account_id == 1,
            Message.triage_state == "closed",
            Resolution.state == "closed",
            Resolution.kind == "KEEP",
        )
        .order_by(Message.provider_id)
    )
    # A concurrent owner decision invalidates the snapshot; never present a stale total.
    candidates = list((await s.execute(query)).all())
    count = 0
    try:
        async with asyncio.timeout(60):
            for index, (provider_id, _) in enumerate(candidates):
                if index:
                    await asyncio.sleep(0.3)
                try:
                    state = await provider.state(provider_id)
                except ProviderError as exc:
                    if exc.status == 404:
                        continue
                    raise
                count += "INBOX" in state["labels"]
    except Exception:
        return None
    return count if candidates == list((await s.execute(query)).all()) else None


def completed(messages, failed):
    failed_ids = {j.payload.get("message_id") for j in failed}
    return sum(
        m.id not in failed_ids
        and (
            m.delivery == "complete"
            or m.delivery == "not_required"
            and m.processing in {"trashed", "archived", "kept", "spam", "already_trash"}
        )
        for m in messages
    )


def body(messages, failed, kept, current=None):
    successful = completed(messages, failed)
    local = (current or now()).astimezone(ZoneInfo("Europe/Moscow"))
    return "\n".join(
        [
            f"почта проверена · {local.day} {MONTHS[local.month - 1]}, {local:%H:%M} мск",
            f"получено новых писем: {len(messages)}",
            f"обработано: {successful} из {len(messages)}",
            f"оставлено во «входящих»: {kept if kept is not None else 'счётчик недоступен'}",
        ]
        + (["есть незавершённая обработка"] if failed or successful < len(messages) else [])
    )
