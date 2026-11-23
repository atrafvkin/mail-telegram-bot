import asyncio
import base64
import copy
import hashlib
from datetime import UTC, datetime

import pytest
from aiogram.types import Update
from conftest import job, legacy_plan, live, save_mail
from pydantic_core import PydanticSerializationError
from sqlalchemy import select
from test_end_to_end import drain
from test_workflows import drain_delivery

from mail_telegram_bot.cards import CARD_VERSION, receipt
from mail_telegram_bot.db import Action, Callback, Event, Job, Message, Part, SenderRule, Setting
from mail_telegram_bot.domain import Attachment
from mail_telegram_bot.mime import parse_gmail
from mail_telegram_bot.runtime import Runtime, persist_updates
from mail_telegram_bot.service import Service
from mail_telegram_bot.ui import UI


@pytest.mark.parametrize("opened", [False, True])
async def test_callback_routing_does_not_serialize_message_tree(service, opened):
    event = Update.model_validate(
        {
            "update_id": 500,
            "callback_query": {
                "id": "callback",
                "from": {"id": 123456, "first_name": "owner", "is_bot": False},
                "chat_instance": "test",
                "data": "short-persisted-token",
                "message": {
                    "message_id": 7,
                    "date": 1,
                    "from": {"id": 777, "first_name": "bot", "is_bot": True},
                    "chat": {"id": 123456, "type": "private"},
                    "text": "private message must not enter callback event storage",
                    "rich_message": {
                        "blocks": [
                            {
                                "type": "list",
                                "items": [{"label": "•", "blocks": [{"type": "paragraph", "text": "тезис"}]}],
                            },
                            {
                                "type": "details",
                                "summary": "Показать полный текст",
                                "is_open": opened,
                                "blocks": [{"type": "paragraph", "text": "private body"}],
                            },
                        ]
                    },
                    "unsupported_nested_extension": object(),
                },
            },
        }
    )
    # Same failure class observed in Railway at persist_updates/model_dump.
    with pytest.raises(PydanticSerializationError):
        event.model_dump(mode="json", exclude_none=True, by_alias=True)
    assert await persist_updates(service.db, [event], service.config, 777) == 501
    async with service.db.sessions() as s:
        data = service.db.decrypt((await s.get(Event, 500)).cipher)
        assert data["callback_query"]["data"] == "short-persisted-token"
        assert {"text", "rich_message"}.isdisjoint(data["callback_query"]["message"])
        assert (await s.get(Setting, 1)).value["poll_offset"] == 501
        assert await s.scalar(select(Job).where(Job.key == "event:500"))


def event_for(token, update_id, card_id=1, owner=123456, bot=777):
    return {
        "update_id": update_id,
        "callback_query": {
            "id": f"query-{update_id}",
            "data": token,
            "from": {"id": owner},
            "message": {
                "message_id": card_id,
                "chat": {"id": 123456, "type": "private"},
                "from": {"id": bot} if bot else {},
            },
        },
    }


async def click(service, command, update_id, message_id=None):
    async with service.db.sessions() as s:
        query = select(Callback).where(Callback.command == command, Callback.used.is_(False))
        if message_id:
            query = query.where(Callback.message_id == message_id)
        token = await s.scalar(query.order_by(Callback.created.desc()).limit(1))
        assert token
        message = await s.get(Message, token.message_id) if token.message_id else None
    await persist_updates(
        service.db, [event_for(token.id, update_id, message.card_id if message else 999)], service.config, 777
    )
    await drain(Runtime(service))
    return token.id


@pytest.mark.parametrize("file_count", [0, 1, 2])
async def test_rich_one_message_with_original_document_bytes(service, ordinary, file_count):
    raw = [b"%PDF-1.4\nfirst\n%%EOF", b"%PDF-1.4\nsecond\n%%EOF"][:file_count]
    ordinary.attachments = [
        Attachment(
            str(i),
            f"{i}.pdf",
            len(data),
            "application/pdf",
            inline_data=base64.urlsafe_b64encode(data).decode(),
        )
        for i, data in enumerate(raw)
    ]
    ordinary.html_present = file_count == 2
    mid = await save_mail(service, ordinary)
    await service.delivery.plan(mid)
    await drain_delivery(service, mid)
    assert len(service.telegram.sent) == 1
    card = service.telegram.sent[0]
    assert ordinary.text in card["text"]
    assert [hashlib.sha256(d["bytes"]).hexdigest() for d in card["documents"][:file_count]] == [
        hashlib.sha256(d).hexdigest() for d in raw
    ]
    assert len(card["documents"]) == file_count + (file_count == 2)
    assert [len(row) for row in card["rows"]] == [3, 2]
    async with service.db.sessions() as s:
        row = await s.get(Message, mid)
        assert (row.card_id, row.card_chat_id, row.card_type, row.card_version, row.delivery) == (
            1,
            123456,
            "rich",
            CARD_VERSION,
            "complete",
        )
    await service.delivery.refresh_card(mid)
    assert len([b for b in service.telegram.edits[-1][1] if b["type"] == "document"]) == len(
        card["documents"]
    )
    assert not list(service.config.temp_dir.iterdir())


async def test_long_text_safe_blocks_and_no_sender_name(service, ordinary):
    ordinary.text = '<b>не разметка & "текст"</b>😀\n' * 3000
    ordinary.sender_name = ""
    mid = await save_mail(service, ordinary)
    await service.delivery.plan(mid)
    await drain_delivery(service, mid)
    card = service.telegram.sent[0]
    assert len(service.telegram.sent) == 1
    assert "Показать начало" in card["text"] and "полный-текст.txt" in card["text"]
    assert ordinary.sender in card["text"]
    assert ordinary.text.rstrip() in next(
        d["bytes"].decode() for d in card["documents"] if d["name"] == "полный-текст.txt"
    )
    assert card["blocks"][0]["text"][0] == "📅 Получено: "
    assert "👤 От:" in card["text"]
    assert len(card["text"].encode()) < 32768


@pytest.mark.parametrize(
    "internal,header,expected",
    [
        (
            str(int(datetime(2026, 11, 15, 22, 30, tzinfo=UTC).timestamp() * 1000)),
            None,
            "16.11.2026, 01:30 МСК",
        ),
        ("bad", "Sun, 15 Nov 2026 22:30:00 +0000", "16.11.2026, 01:30 МСК"),
        (None, "not a date", "время получения неизвестно"),
        ("999999999999999999999999", None, "время получения неизвестно"),
        (None, "Sun, 15 Nov 2026 22:30:00", "время получения неизвестно"),
    ],
)
def test_gmail_timestamp_and_explicit_date_fallback(internal, header, expected):
    payload = {
        "id": "test",
        "internalDate": internal,
        "payload": {
            "headers": [
                {"name": "From", "value": "=?utf-8?b?0JvRkdGI0LA=?= <sender@example.org>"},
                {"name": "Reply-To", "value": "wrong@example.org"},
            ]
        },
    }
    if header:
        payload["payload"]["headers"].append({"name": "Date", "value": header})
    mail = parse_gmail(payload)
    label, text = receipt(mail)
    assert text == expected
    if internal == "bad":
        assert "Дата из письма" in label and mail.received_source == "unknown"
    assert mail.sender == "sender@example.org" and mail.sender_name == "Лёша"


@pytest.mark.parametrize(
    "command,phrase",
    [
        ("KEEP", "оставлено"),
        ("ARCHIVE", "архив"),
        ("TRASH", "корзину"),
        ("ALWAYS_ARCHIVE", "архив"),
        ("ALWAYS_TRASH", "корзину"),
    ],
)
async def test_all_five_buttons_through_persistent_event_pipeline_review(service, ordinary, command, phrase):
    mid = await save_mail(service, ordinary)
    await service.delivery.plan(mid)
    await drain(Runtime(service))
    before = copy.deepcopy(service.provider.messages["m1"])
    token = await click(service, command, 600, mid)
    if command.startswith("ALWAYS"):
        async with service.db.sessions() as s:
            assert not list((await s.scalars(select(SenderRule))).all())
        from mail_telegram_bot.display import rich_plain

        assert len(service.telegram.sent) == 1  # Confirmation edits the clicked card, never an old menu.
        assert any(
            mid == 1 and "после подтверждения" in rich_plain(blocks)
            for mid, blocks, _ in service.telegram.edits
        )
        await click(service, "set_rule", 601)
        async with service.db.sessions() as s:
            rule = await s.scalar(select(SenderRule))
            assert rule.sender == ordinary.sender and rule.account_id == 1
            assert rule.action == command.removeprefix("ALWAYS_")
    async with service.db.sessions() as s:
        message = await s.get(Message, mid)
        assert "Разобрано в режиме проверки. Почта не изменена" in message.operation_status
        assert message.triage_state == "closed" and not message.resolved
        assert service.telegram.deleted == [1]
        actions_before = len((await s.scalars(select(Action))).all())
    await persist_updates(service.db, [event_for(token, 602)], service.config, 777)
    await drain(Runtime(service))
    async with service.db.sessions() as s:
        assert len((await s.scalars(select(Action))).all()) == actions_before
    assert not service.provider.mutations
    assert service.provider.messages["m1"] == before


@pytest.mark.parametrize("command", ["KEEP", "ARCHIVE", "TRASH"])
async def test_actions_and_undo_refresh_rich_preserving_files(service, ordinary, command):
    ordinary.labels += ["UNREAD"]
    ordinary.html_present = True
    await live(service.db)
    mid = await save_mail(service, ordinary)
    await service.delivery.plan(mid)
    await drain(Runtime(service))
    await click(service, command, 700, mid)
    async with service.db.sessions() as s:
        action = await s.scalar(select(Action).where(Action.state == "done"))
    await UI(service).command(job("command", command="undo", action_id=action.id))
    await drain(Runtime(service))
    assert set(service.provider.messages["m1"].labels) == set(ordinary.labels)
    assert any(b["type"] == "document" for b in service.telegram.edits[-1][1])
    assert "разбор отменён" in str(service.telegram.edits[-1][1])


async def test_timeout_after_acceptance_is_uncertain_and_not_resent_after_restart(
    service, ordinary, monkeypatch
):
    mid = await save_mail(service, ordinary)
    await service.delivery.plan(mid)
    real = service.telegram.rich

    async def ambiguous(*args, **kwargs):
        await real(*args, **kwargs)
        raise TimeoutError("accepted but reply lost")

    monkeypatch.setattr(service.telegram, "rich", ambiguous)
    assert await service.delivery.part(mid)
    restarted = Service(service.db, service.provider, service.telegram, service.engine, service.config)
    assert await restarted.delivery.part(mid)
    async with service.db.sessions() as s:
        assert (await s.get(Message, mid)).delivery == "uncertain"
        assert (await s.scalar(select(Part))).state == "uncertain"
    await UI(restarted).command(job("command", command="view", message_id=mid))
    assert len(service.telegram.sent) == 1


async def test_concurrent_delivery_uploads_only_once(service, ordinary):
    mid = await save_mail(service, ordinary)
    await service.delivery.plan(mid)
    await asyncio.gather(service.delivery.part(mid), service.delivery.part(mid))
    await drain_delivery(service, mid)
    assert len(service.telegram.sent) == 1


async def test_more_than_fifty_documents_are_minimal_linked_parts(service, ordinary):
    ordinary.attachments = [
        Attachment(str(i), f"{i}.txt", 1, "text/plain", inline_data="eA==") for i in range(51)
    ]
    mid = await save_mail(service, ordinary)
    await service.delivery.plan(mid)
    await drain_delivery(service, mid)
    assert len(service.telegram.sent) == 2
    assert [len(c["documents"]) for c in service.telegram.sent] == [50, 1]
    assert service.telegram.sent[1]["reply"] == 1
    assert "часть 2/2" in service.telegram.sent[1]["text"]


async def test_legacy_and_new_callbacks_survive_service_restart_and_reject_non_owner(service, ordinary):
    old = await save_mail(service, ordinary)
    await legacy_plan(service, old)
    await drain(Runtime(service))
    other = copy.deepcopy(ordinary)
    other.provider_id = "second"
    new = await save_mail(service, other)
    await service.delivery.plan(new)
    await drain(Runtime(service))
    restarted = Service(service.db, service.provider, service.telegram, service.engine, service.config)
    for i, mid in enumerate([old, new]):
        await click(restarted, "ARCHIVE", 800 + i, mid)
    async with service.db.sessions() as s:
        assert len((await s.scalars(select(Action))).all()) == 2
        cb = await s.scalar(
            select(Callback)
            .where(Callback.message_id == new, Callback.command == "TRASH", Callback.used.is_(False))
            .limit(1)
        )
        card_id = (await s.get(Message, new)).card_id
    await persist_updates(service.db, [event_for(cb.id, 810, card_id, owner=999)], service.config, 777)
    await drain(Runtime(service))
    async with service.db.sessions() as s:
        assert not await s.get(Event, 810)
    # InaccessibleMessage has no 'from': binding, owner and chat still identify the exact old card.
    await persist_updates(service.db, [event_for(cb.id, 811, card_id, bot=None)], service.config, 777)
    await drain(Runtime(service))
    assert not service.provider.mutations
    async with service.db.sessions() as s:
        assert (await s.get(Callback, cb.id)).used


async def test_gmail_error_is_visible_and_delete_failure_never_repeats_mail_mutation(
    service, ordinary, monkeypatch
):
    await live(service.db)
    mid = await save_mail(service, ordinary)
    await service.delivery.plan(mid)
    await drain(Runtime(service))
    original_state = service.provider.state

    async def unavailable(*args):
        raise ConnectionError("gmail unavailable")

    monkeypatch.setattr(service.provider, "state", unavailable)
    await click(service, "ARCHIVE", 900, mid)
    assert not service.provider.mutations
    assert any("действие не завершено" in x.get("text", "") for x in service.telegram.sent)
    monkeypatch.setattr(service.provider, "state", original_state)
    original_edit = service.telegram.delete

    async def broken_edit(*args):
        raise ConnectionError("telegram edit unavailable")

    monkeypatch.setattr(service.telegram, "delete", broken_edit)
    await UI(service).command(job("command", command="retry"))
    await drain(Runtime(service))
    assert len(service.provider.mutations) == 1
    async with service.db.sessions() as s:
        assert await s.scalar(select(Action).where(Action.state == "done"))
        assert await s.scalar(select(Job).where(Job.kind == "cleanup", Job.state == "failed"))
    monkeypatch.setattr(service.telegram, "delete", original_edit)
    await UI(service).command(job("command", command="retry"))
    await drain(Runtime(service))
    assert len(service.provider.mutations) == 1
    assert service.telegram.deleted == [1]
