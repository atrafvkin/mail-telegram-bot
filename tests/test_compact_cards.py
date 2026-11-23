import base64
import json

import pytest
from aiogram.types import InputRichBlockDetails, InputRichBlockList, InputRichMessage
from conftest import save_mail
from sqlalchemy import select
from test_presentation import install, response
from test_workflows import drain_delivery

from mail_telegram_bot.cards import definitions
from mail_telegram_bot.db import Presentation, uid
from mail_telegram_bot.display import rich_plain
from mail_telegram_bot.mime import parse_gmail
from mail_telegram_bot.presentation import PROMPT_VERSION, UNAVAILABLE, fallback, source_hash


def details(blocks):
    (fold,) = [b for b in blocks if b["type"] == "details"]
    return fold


@pytest.mark.parametrize(
    "original,abstract,points",
    [
        ("Получили. Спасибо!", "Автор подтвердил получение.", []),
        (
            "Workshop rescheduled. Meet on 24.11.2026 in the Cedar room. Bring the workbook.\n\nRegards, Jo",
            "Отправитель перенёс занятие.",
            ["Встреча назначена на 24.11.2026.", "Место встречи: зал Cedar.", "Нужно принести тетрадь."],
        ),
    ],
)
async def test_one_closed_native_card_with_visible_russian_abstract(
    service, ordinary, original, abstract, points
):
    ordinary.text = original
    mid = await save_mail(service, ordinary)
    client = install(service, response(original, [abstract], points=points))
    await service.delivery.plan(mid)
    await drain_delivery(service, mid)
    (card,) = service.telegram.sent
    blocks = card["blocks"]
    wire = InputRichMessage(blocks=blocks)
    (fold,) = [b for b in wire.blocks if isinstance(b, InputRichBlockDetails)]
    assert fold.summary == "Показать полный текст" and "is_open" not in fold.model_dump(exclude_none=True)
    assert rich_plain(details(blocks)["blocks"]) == original
    visible = [b for b in blocks if b["type"] != "details"]
    assert original not in str(visible) and abstract in str(visible)
    assert all(x in rich_plain(blocks[0]) for x in ["МСК", ordinary.sender, ordinary.subject])
    lists = [b for b in wire.blocks if isinstance(b, InputRichBlockList)]
    assert [rich_plain(i.model_dump()["blocks"]) for lst in lists for i in lst.items] == points
    assert [len(row) for row in card["rows"]] == [3, 2]
    await service.delivery.plan(mid)
    await service.delivery.refresh_card(mid)
    assert str(service.telegram.edits[-1][1]).count("режим проверки: почта") == 1
    assert len(service.telegram.sent) == len(client.calls) == 1
    async with service.db.sessions() as session:
        row = await session.scalar(select(Presentation).where(Presentation.message_id == mid))
        assert (
            row.prompt_version == PROMPT_VERSION
            and service.db.decrypt(row.content_cipher)["key_points_ru"] == points
        )


@pytest.mark.parametrize(
    "points,valid",
    [
        (["Автор просит ответить.", "Нужен ответ до 25.11.", "нужен ответ до 25.11!"], True),
        (["Стоимость 50 евро."], False),
        (["Срок до 21.11."], False),
        (["The payment is due."], False),
        (["Один пункт."] * 5, False),
    ],
)
async def test_points_checked_against_current_message_only(service, ordinary, points, valid):
    ordinary.text = "Ответьте до 25.11. Код 1500.\n\nOn Monday Jo wrote:\n> Срок до 21.11. Стоимость 50 евро."
    mid = await save_mail(service, ordinary)
    client = install(service, response(ordinary.text, ["Автор просит ответить."], points=points))
    await service.delivery.plan(mid)
    await drain_delivery(service, mid)
    data = json.loads(client.calls[0]["input"][1]["content"])
    assert "21.11." in data["body"] and "21.11." not in data["current_message"]
    blocks = service.telegram.sent[0]["blocks"]
    assert "Код 1500." in rich_plain(details(blocks)["blocks"]) and "> Срок до 21.11." in rich_plain(
        details(blocks)["blocks"]
    )
    if valid:
        (lst,) = [b for b in blocks if b["type"] == "list"]
        assert [rich_plain(i["blocks"]) for i in lst["items"]] == ["Нужен ответ до 25.11."]
    else:
        assert UNAVAILABLE in str(blocks) and not any(b["type"] == "list" for b in blocks)


async def test_stored_v1_result_with_no_points_reused_for_new_card(service, ordinary):
    mid = await save_mail(service, ordinary)
    old = fallback(ordinary)
    old.update(summary_valid=True, body_valid=True, summary_sentences_ru=["Документы готовы."])
    old.pop("key_points_ru")
    async with service.db.sessions.begin() as s:
        s.add(
            Presentation(
                id=uid(),
                message_id=mid,
                account_id=1,
                provider_id=ordinary.provider_id,
                source_hash=source_hash(ordinary),
                model="gpt-6-luna",
                prompt_version="mail-presentation-1",
                status="ready",
                content_cipher=service.db.encrypt(old),
                attempts=1,
            )
        )
    client = install(service)
    await service.delivery.plan(mid)
    await drain_delivery(service, mid)
    (card,) = service.telegram.sent
    assert not client.calls and "Документы готовы." in card["text"]
    assert "Основные тезисы" not in card["text"] and details(card["blocks"])


@pytest.mark.parametrize("mime", ["message/rfc822", "multipart/mixed"])
async def test_structured_attachment_separated_from_all_model_input(service, mime):
    def body(text):
        return {"mimeType": "text/plain", "body": {"data": base64.urlsafe_b64encode(text.encode()).decode()}}

    outer = "Проверьте письмо.\n\n> Это цитата автора."
    part = {
        "mimeType": mime,
        "filename": "forward.eml",
        "parts": [body("PRIVATE_ATTACHMENT_CONTENT")],
    }
    mail = parse_gmail(
        {
            "id": "nested1",
            "internalDate": "4000",
            "payload": {"mimeType": "multipart/mixed", "parts": [body(outer), part]},
        }
    )
    assert "PRIVATE_ATTACHMENT_CONTENT" in mail.text  # preserve the established filter/cache identity
    assert mail.display_text == outer and mail.structured_attachment
    mid = await save_mail(service, mail)
    client = install(service, response(outer, ["Автор просит проверить письмо."]))
    await service.delivery.plan(mid)
    await drain_delivery(service, mid)
    assert "PRIVATE_ATTACHMENT_CONTENT" not in client.calls[0]["input"][1]["content"]
    (card,) = service.telegram.sent
    assert rich_plain(details(card["blocks"])["blocks"]) == outer
    assert [f["name"] for f in card["documents"]] == ["оригинал.eml"]


async def test_unproven_legacy_nested_body_is_never_sent(service, ordinary):
    ordinary.nested_mail, ordinary.structured_attachment = True, None
    mid = await save_mail(service, ordinary)
    client = install(service)
    await service.delivery.plan(mid)
    await drain_delivery(service, mid)
    (card,) = service.telegram.sent
    assert not client.calls and UNAVAILABLE in card["text"] and details(card["blocks"])
    assert card["documents"] and [len(row) for row in card["rows"]] == [3, 2]


def test_telegram_block_overflow_preserves_entire_original_as_file(ordinary):
    ordinary.display_protected = ["x\ny"]
    ordinary.text = ("note x\ny " * 225).strip()
    ((_, _, part),) = definitions(ordinary, "fixture", [], "review")
    assert details(part["blocks"])["summary"] == "Показать начало"
    assert any("полный-текст.txt" in rich_plain(b) for b in part["blocks"] if b["type"] != "details")
    (file,) = part["files"]
    assert file["text"].endswith(ordinary.text) and file["name"] == "полный-текст.txt"
