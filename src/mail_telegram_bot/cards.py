"""Safe, deterministic rich blocks. Email HTML is never Telegram markup."""

from datetime import UTC, datetime
from zoneinfo import ZoneInfo

from .display import body_text, normalize_blocks, rich_body
from .domain import Mail
from .presentation import UNAVAILABLE, fallback

CARD_VERSION = 4
MEDIA_LIMIT = 50
# Conservative UTF-8 byte budget, reserving space for status/filenames.
TEXT_BUDGET = 28_000


def paragraph(text):
    return {"type": "paragraph", "text": text}


def bold(text):
    return {"type": "bold", "text": text}


def utf8_prefix(value, budget):
    return value.encode("utf-8")[:budget].decode("utf-8", errors="ignore")


def receipt(mail: Mail):
    try:
        if mail.received_source == "internalDate":
            stamp = mail.received_ms
            label = "📅 Получено: "
        elif mail.date_header_ms is not None:
            stamp = mail.date_header_ms
            label = "📅 Дата из письма: "
        else:
            return "📅 Получено: ", "время получения неизвестно"
        date = datetime.fromtimestamp(stamp / 1000, UTC).astimezone(ZoneInfo("Europe/Moscow"))
        return label, date.strftime("%d.%m.%Y, %H:%M") + " МСК"
    except (ValueError, OverflowError, OSError):
        return "📅 Получено: ", "время получения неизвестно"


def definitions(mail: Mail, message_id, rows, mode, prepared=None):
    """One rich part normally; split only when Telegram's 50-file limit requires it."""
    prepared = prepared or fallback(mail)
    summary = " ".join(prepared["summary_sentences_ru"]) if prepared["summary_valid"] else UNAVAILABLE
    points = prepared.get("key_points_ru", []) if prepared["summary_valid"] else []
    label, date = receipt(mail)
    sender = mail.sender_name or mail.sender or "отправитель неизвестен"
    subject = mail.subject or "без темы"
    address = f" <{mail.sender}>" if mail.sender_name and mail.sender else ""
    header_plain = f"{label}{date}\n👤 От: {sender}{address}\nТема: {subject}"
    files = [{"kind": "attachment", "part": vars(a), "name": a.name} for a in mail.attachments]
    header_large = len(header_plain.encode("utf-8")) > 6000 or len(sender.encode("utf-8")) > 1800
    header = paragraph(
        [
            label,
            bold(date),
            "\n👤 От: ",
            bold(utf8_prefix(sender, 1800)),
            utf8_prefix(address, 1800) if header_large else address,
            "\nТема: ",
            utf8_prefix(subject, 2000) if header_large else subject,
        ]
    )
    body = body_text(mail, prepared) or "[текст отсутствует; см. вложения и оригинал]"
    fits = not header_large and len((header_plain + summary + "".join(points) + body).encode()) <= TEXT_BUDGET
    full_blocks = rich_body(body, mail.display_protected, mail.display_links) if fits else []
    # Telegram counts nested blocks and documents toward the 500-block limit.
    full_file = not fits or len(full_blocks) > 420
    if full_file:
        full = header_plain + "\n\n" + body
        files.append({"kind": "text", "name": "полный-текст.txt", "text": full})
        full_blocks = [paragraph(utf8_prefix(body, 8000))]
    if mail.html_present or mail.problems or mail.nested_mail or mail.structured_attachment:
        files.append({"kind": "raw", "name": "оригинал.eml"})
    groups = [files[i : i + MEDIA_LIMIT] for i in range(0, len(files), MEDIA_LIMIT)] or [[]]
    result = []
    for index, group in enumerate(groups):
        blocks = [header]
        if index == 0:
            blocks.append(paragraph([bold("Кратко"), "\n", summary]))
            if points:
                blocks.append(paragraph(bold("Основные тезисы")))
                blocks.append({"type": "list", "items": [{"blocks": [paragraph(p)]} for p in points]})
            blocks.append(
                {
                    "type": "details",
                    "summary": "Показать начало" if full_file else "Показать полный текст",
                    "blocks": full_blocks,
                }
            )
            if full_file:
                blocks.append(paragraph("Полный текст и заголовки в файле полный-текст.txt."))
        if len(groups) > 1:
            blocks.append(
                paragraph(f"письмо {message_id} · часть {index + 1}/{len(groups)}; превышен лимит 50 файлов")
            )
        if mode == "review":
            blocks.append({"type": "footer", "text": "режим проверки: почта не изменяется"})
        result.append(
            (f"rich:{index}", "rich", {"blocks": normalize_blocks(blocks), "files": group, "rows": rows})
        )
    return result


def status_text(message):
    names = {
        "complete": "полностью",
        "partial": "частично",
        "sending": "отправляется",
        "uncertain": "не подтверждена",
    }
    text = "доставка: " + names.get(message.delivery, message.delivery)
    if message.operation_status:
        text += "\n" + message.operation_status
    elif message.processing == "review":
        text += "\nрежим проверки: почта не изменена"
        if message.decision.get("rule_id") == "sender":
            text += (
                "\nсохранённое правило точного отправителя: "
                + message.decision["action"].lower()
                + " (предпросмотр)"
            )
    if message.problem:
        text += "\n" + message.problem
    return utf8_prefix(text, 1800)
