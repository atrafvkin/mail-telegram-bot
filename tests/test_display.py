import asyncio
import copy
import hashlib
import json
import re

import pytest
from aiogram.types import InputRichMessage
from conftest import ROOT, job, save_mail
from sqlalchemy import select
from test_end_to_end import drain
from test_presentation import install, response
from test_workflows import drain_delivery

from mail_telegram_bot.cards import definitions
from mail_telegram_bot.db import Message, Part, Presentation
from mail_telegram_bot.display import html_display, normalize_blocks, normalize_text, rich_plain
from mail_telegram_bot.display_repair import DisplayRepair
from mail_telegram_bot.mime import parse_eml
from mail_telegram_bot.presentation import fallback
from mail_telegram_bot.runtime import Runtime
from mail_telegram_bot.service import Service


def fixture_mail():
    raw = (
        (ROOT / "tests/fixtures/layout-padding.eml")
        .read_bytes()
        .replace(b"<body>", b"<body>" + b"<div> \n</div>\n" * 255)
    )
    return parse_eml(raw, provider_id="layout", received_ms=2000), raw


def test_synthetic_real_world_layout_preserves_words_links_and_serialized_body():
    mail, raw = fixture_mail()
    assert mail.preserve_layout and mail.text.count("\n") > 250
    before = hashlib.sha256(raw).hexdigest()
    value = definitions(mail, "fixture-id", [], "review")[0][2]
    payload = InputRichMessage(blocks=value["blocks"], skip_entity_detection=True).model_dump(
        mode="json", exclude_none=True
    )
    body = "\n".join(
        rich_plain(b.get("text", ""))
        for b in next(b["blocks"] for b in payload["blocks"] if b["type"] == "details")
    )
    for phrase in [
        "Можно выбрать другой вариант",
        "Иван Примеров",
        "482761",
        "12 500 ₽",
        "20.11.2026",
        "👩🏽‍💻",
        "می‌روم",
        "Вы получили письмо по подписке",
    ]:
        assert phrase in body
    assert not re.search(r"\n{3,}", body) and "\u2800" not in body
    assert "discard()" not in body and ".spacer" not in body
    assert "https://service.example/item?id=42&lang=ru" in json.dumps(payload)
    assert "Открыть заявку" in body and "html" not in body
    assert '"type": "url"' in json.dumps(payload)
    assert hashlib.sha256(raw).hexdigest() == before
    assert len(body.splitlines()) < 50


def test_plain_padding_joiners_verse_tables_and_code():
    assert (
        normalize_text("\r\n \t\u00a0\r\nПривет   мир!\n\n\n \u200c\u2800\nПодпись\n \n")
        == "Привет мир!\n\nПодпись"
    )
    meaningful = "👨‍👩‍👧‍👦 می‌روم\n\nстрока стиха\n    строка с отступом\n\na\tb\n1\t2\n\n```py\nif x:\n    print('a   b')\n\n\n    done()\n```"
    assert normalize_text(meaningful) == meaningful
    assert normalize_text(normalize_text(meaningful)) == meaningful


def test_html_data_grid_pre_inline_code_and_empty_images():
    html = '<table role="presentation"><tr><td><table><caption>Счёт</caption><tr><th>Клиент</th><th>Месяц</th><th>Сумма</th></tr><tr><td rowspan="2">Иван</td><td>май</td><td>42</td></tr><tr><td>июнь</td><td>53</td></tr></table></td></tr></table><p>Пример:</p><pre>if x:\n    a = "  x"\n\n\n    done()</pre><p><code>a  b</code> и обычный текст</p><p><a href="https://example.org"><img width="400" alt="Описание" src="missing"></a></p>'
    text, protected = html_display(html)
    assert "Клиент | Месяц | Сумма" in text
    assert "Иван | май | 42\nИван | июнь | 53" in text
    assert 'if x:\n    a = "  x"\n\n\n    done()' in text
    assert "a  b" in text and "Описание (https://example.org)" in text
    assert normalize_text(text, protected) == text
    mail, _ = fixture_mail()
    mail.display_text, mail.display_protected = text, protected
    blocks = definitions(mail, "fixture", [], "review")[0][2]["blocks"]
    blocks = next(b["blocks"] for b in blocks if b["type"] == "details")
    assert len([b for b in blocks if b["type"] == "pre"]) == 1
    assert "обычный текст" in rich_plain(blocks) and "\n\n\n    done()" in rich_plain(blocks)
    InputRichMessage(blocks=blocks).model_dump(mode="json")


def test_final_blocks_remove_empty_nodes_preserve_documents_and_links():
    blocks = [
        {"type": "paragraph", "text": ["\n\n", {"type": "bold", "text": "\u00a0\u2800"}]},
        {"type": "divider"},
        {
            "type": "paragraph",
            "text": [
                "\n\nПривет\n\n\n",
                {"type": "url", "url": "https://example.org/?x=42", "text": "ссылка"},
                "\n\n\nПодпись\n",
            ],
        },
        {"type": "divider"},
        {"type": "divider"},
        {"type": "document", "document": {"type": "document", "media": "existing-file-id"}},
    ]
    cleaned = normalize_blocks(blocks)
    assert len(cleaned) == 3
    assert not re.search(r"\n{3,}", rich_plain(cleaned))
    assert cleaned[-1] == blocks[-1]
    from aiogram import Bot

    bot = Bot("123456:synthetic-test-token")
    encoded = bot.session.prepare_value(InputRichMessage(blocks=cleaned), bot=bot, files={})
    assert json.loads(encoded)["blocks"][-1]["document"]["media"] == "existing-file-id"


@pytest.mark.parametrize("gpt", [True, False])
async def test_gpt_fallback_cache_restart_and_attachment_hashes(service, gpt):
    mail, raw = fixture_mail()
    mid = await save_mail(service, mail)
    client = (
        install(service, response(mail.display_text))
        if gpt
        else install(service, TimeoutError(), TimeoutError())
    )
    await service.delivery.plan(mid)
    await drain_delivery(service, mid)
    async with service.db.sessions() as s:
        p = await s.scalar(select(Presentation))
        stamp = (p.status, p.attempts, p.request_id)
        part = await s.scalar(select(Part))
        original_content = service.db.decrypt(part.content_cipher)
    before_files = copy.deepcopy(service.telegram.sent[0]["documents"])
    calls = len(client.calls)
    restarted = Service(service.db, service.provider, service.telegram, service.engine, service.config)
    assert await restarted.delivery.presenter.prepare(mid, mail)
    await restarted.delivery.refresh_card(mid)
    async with service.db.sessions() as s:
        p = await s.scalar(select(Presentation))
        assert (p.status, p.attempts, p.request_id) == stamp
        assert service.db.decrypt((await s.get(Part, part.id)).content_cipher) == original_content
    assert len(client.calls) == calls and len(service.telegram.sent) == 1
    assert service.telegram.sent[0]["documents"] == before_files
    assert [b for b in service.telegram.edits[-1][1] if b["type"] == "document"] == [
        b for b in original_content["rendered"] if b["type"] == "document"
    ]
    assert "\n\n\n" not in rich_plain(service.telegram.edits[-1][1])


def legacy_rendered(content, body):
    # Use the actual v3 heading/body layout, independently of the current card template.
    return [
        {"type": "paragraph", "text": "Текст письма"},
        {"type": "paragraph", "text": body},
        {"type": "footer", "text": "режим проверки"},
        *(b for b in content["rendered"] if b["type"] == "document"),
    ]


async def test_repair_old_cache_in_place_and_skip_closed_card(service):
    mail, _ = fixture_mail()
    mid = await save_mail(service, mail)
    await service.delivery.plan(mid)
    await drain_delivery(service, mid)
    async with service.db.sessions.begin() as s:
        row = await s.get(Message, mid)
        old = mail.to_dict()
        old.pop("display_text")
        old.pop("display_protected")
        row.content_cipher = service.db.encrypt(old)
        p = await s.scalar(select(Part))
        content = service.db.decrypt(p.content_cipher)
        content["rendered"] = legacy_rendered(content, mail.text)
        p.content_cipher = service.db.encrypt(content)
        original_files = [b for b in content["rendered"] if b["type"] == "document"]
        cache = await s.scalar(select(Presentation))
        cache.content_cipher = service.db.encrypt({**fallback(mail), "formatted_body": mail.text})
    repair = DisplayRepair(service)
    await repair.schedule()
    await drain(Runtime(service))
    async with service.db.sessions() as s:
        row = await s.get(Message, mid)
        p = await s.get(Part, p.id)
        updated = service.db.decrypt(p.content_cipher)
        assert row.card_id == p.telegram_id == 1 and row.generation == 0 and row.revision == 0
        assert updated["display_repair"]["state"] == "done"
        assert original_files == [b for b in updated["rendered"] if b["type"] == "document"]
        assert "\n\n\n" not in rich_plain(updated["rendered"])
    assert len(service.telegram.sent) == 1 and not service.provider.mutations
    count = len(service.telegram.edits)
    await repair.schedule()
    await drain(Runtime(service))
    assert len(service.telegram.edits) == count


async def test_repair_edit_failure_retries_prepared_payload_without_resending(service, ordinary, monkeypatch):
    mid = await save_mail(service, ordinary)
    await service.delivery.plan(mid)
    await drain_delivery(service, mid)
    async with service.db.sessions.begin() as s:
        p = await s.scalar(select(Part))
        content = service.db.decrypt(p.content_cipher)
        content["rendered"] = legacy_rendered(content, "\n" * 30 + ordinary.text)
        p.content_cipher = service.db.encrypt(content)
    real_edit = service.telegram.edit_rich
    calls = []

    async def interrupted(*args):
        calls.append(args)
        if len(calls) == 1:
            raise ConnectionError("synthetic edit timeout")
        return await real_edit(*args)

    monkeypatch.setattr(service.telegram, "edit_rich", interrupted)
    repair = DisplayRepair(service)
    task = job("display_repair", mid, part_id=p.id, generation=0)
    with pytest.raises(ConnectionError):
        await repair.repair(task)
    assert await repair.repair(task)
    assert len(calls) == 2 and calls[0][0] == calls[1][0] == 1
    assert len(service.telegram.sent) == 1 and not service.provider.mutations


async def test_closing_action_and_background_repair_share_lock(service, monkeypatch):
    mail, _ = fixture_mail()
    mid = await save_mail(service, mail)
    await service.delivery.plan(mid)
    await drain_delivery(service, mid)
    async with service.db.sessions.begin() as s:
        row = await s.get(Message, mid)
        old = mail.to_dict()
        old["display_text"] = None
        row.content_cipher = service.db.encrypt(old)
        p = await s.scalar(select(Part))
        content = service.db.decrypt(p.content_cipher)
        content["rendered"] = legacy_rendered(content, "\n" * 30 + mail.text)
        p.content_cipher = service.db.encrypt(content)
    entered, release = asyncio.Event(), asyncio.Event()
    real_get = service.provider.get

    async def waiting(provider_id):
        entered.set()
        await release.wait()
        return await real_get(provider_id)

    monkeypatch.setattr(service.provider, "get", waiting)
    repair = DisplayRepair(service)
    task = job("display_repair", mid, part_id=p.id, generation=0)
    pending = asyncio.create_task(repair.repair(task))
    await asyncio.wait_for(entered.wait(), 3)
    action = job("action", mid, revision=0)
    action.payload["kind"] = "KEEP"
    try:
        assert await service.action(action) is False
    finally:
        release.set()
    assert await pending
    assert await service.action(action)
    count = len(service.telegram.edits)
    assert await repair.repair(task)
    assert len(service.telegram.edits) == count
    async with service.db.sessions.begin() as s:
        (await s.get(Message, mid)).triage_state = "closed"
    await repair.repair(job("display_repair", mid, part_id=p.id, generation=0))
    assert len(service.telegram.edits) == count
