import base64
import re
from datetime import UTC, datetime
from email import policy
from email.header import decode_header, make_header
from email.parser import BytesParser
from email.utils import getaddresses, parsedate_to_datetime

from bs4 import BeautifulSoup

from .display import html_display, normalize_text
from .domain import Attachment, Mail, address
from .finance_text import financial_text


def decode64(value: str) -> bytes:
    return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))


def header_text(value: str, problems: list[str]) -> str:
    try:
        return str(make_header(decode_header(value)))
    except (LookupError, UnicodeError, ValueError):
        problems.append("неподдерживаемая кодировка заголовка")
        return value


def parse_gmail(data: dict) -> Mail:
    try:
        raw_date = data.get("internalDate")
        if isinstance(raw_date, bool) or not re.fullmatch(r"[0-9]+", str(raw_date)):
            raise ValueError("invalid timestamp")
        received_ms = int(raw_date)
        datetime.fromtimestamp(received_ms / 1000, UTC)
        source = "internalDate"
    except (ValueError, TypeError, OverflowError, OSError):
        received_ms, source = 0, "unknown"
    mail = Mail(
        data["id"],
        data.get("threadId", ""),
        received_ms,
        data.get("labelIds", []),
        str(data.get("historyId", "")),
    )
    mail.received_source = source
    payload = data.get("payload", {})
    mail.finance_text = financial_text(payload)
    mail.structured_attachment = False
    for item in payload.get("headers", []):
        mail.headers.setdefault(item["name"].lower(), []).append(header_text(item["value"], mail.problems))
    mail.subject = mail.header("subject")
    if source == "unknown":
        try:
            if len(mail.headers.get("date", [])) != 1:
                raise ValueError("ambiguous date")
            date = parsedate_to_datetime(mail.header("date"))
            if date.tzinfo is None:
                raise ValueError("date without timezone")
            mail.date_header_ms = int(date.timestamp() * 1000)
        except (ValueError, TypeError, OverflowError, OSError):
            pass
    from_values = mail.headers.get("from", [])
    pairs = getaddresses(from_values)
    try:
        if len(from_values) != 1 or len(pairs) != 1:
            raise ValueError("неоднозначный from")
        mail.sender_name, sender = pairs[0]
        mail.sender = address(sender)
    except ValueError:
        mail.problems.append("неоднозначный from")
    texts, displays = [], []

    def walk(part, path, inside_file=False):
        mime = part.get("mimeType", "application/octet-stream").lower()
        headers = {h["name"].lower(): h["value"] for h in part.get("headers", [])}
        name = header_text(part.get("filename", ""), mail.problems)
        body = part.get("body", {})
        if mime == "message/rfc822":
            mail.nested_mail = True
        if mime == "text/calendar":
            mail.calendar = True
        is_file = bool(name) or mime not in {"text/plain", "text/html"} and not mime.startswith("multipart/")
        is_file = is_file or headers.get("content-disposition", "").lower().startswith("attachment")
        if is_file and (body.get("attachmentId") or "data" in body or not part.get("parts")):
            mail.attachments.append(
                Attachment(
                    path,
                    name or f"вложение-{path}.{'eml' if mime == 'message/rfc822' else 'bin'}",
                    int(body.get("size", 0)),
                    mime,
                    body.get("attachmentId"),
                    body.get("data"),
                )
            )
            return
        children = part.get("parts", [])
        if children:
            if is_file:
                # Gmail can expand attached messages into child MIME parts without raw bytes.
                # Keep the canonical filtering input and original EML, but isolate the display body.
                inside_file = mail.structured_attachment = True
            # alternative contains equivalent renditions; preserve html separately via original.eml.
            if mime == "multipart/alternative":
                preferred = next((p for p in children if p.get("mimeType") == "text/plain"), None)
                for i, child in enumerate(children):
                    if child.get("mimeType") == "text/html":
                        mail.html_present = True
                    if (
                        preferred is None
                        or child is preferred
                        or child.get("mimeType") not in {"text/plain", "text/html"}
                    ):
                        walk(child, f"{path}.{i}", inside_file)
            else:
                for i, child in enumerate(children):
                    walk(child, f"{path}.{i}", inside_file)
            return
        if mime.startswith("multipart/"):
            mail.problems.append("повреждённая mime-структура")
            return
        if body.get("attachmentId"):
            mail.attachments.append(
                Attachment(path, f"текст-{path}.txt", int(body.get("size", 0)), mime, body["attachmentId"])
            )
            mail.problems.append("текст вынесен во внешний mime-файл")
            return
        raw = decode64(body.get("data", ""))
        charset_match = re.search(
            r'charset\s*=\s*["\']?([^\s;"\']+)', headers.get("content-type", ""), re.IGNORECASE
        )
        charset = charset_match.group(1) if charset_match else "utf-8"
        try:
            text = raw.decode(charset, errors="strict")
        except (LookupError, UnicodeError):
            mail.problems.append("неподдерживаемая кодировка текста")
            text = raw.decode("utf-8", errors="replace")
        if mime == "text/html":
            mail.html_present = True
            html = text
            soup = BeautifulSoup(text, "html.parser")
            mail.preserve_layout = mail.preserve_layout or bool(soup.select("table, pre, code"))
            if soup.select("blockquote, .gmail_quote, .yahoo_quoted"):
                mail.problems.append("цитата в html: автоматическая фильтрация отключена")
            for el in soup(["script", "style", "head"]):
                el.decompose()
            text = soup.get_text("\n")
            if not inside_file:
                display, protected = html_display(html, mail.display_links)
                displays.append(display)
                mail.display_protected.extend(protected)
        elif not inside_file:
            displays.append(normalize_text(text))
        texts.append(text)

    try:
        walk(payload, "0")
    except (ValueError, TypeError, KeyError):
        mail.problems.append("ошибка mime-разбора; требуется оригинал")
    mail.text = "\n\n".join(texts)
    # Filtering and cache identities retain the historical source extraction.
    # Only the independently stored presentation copy loses email layout.
    if (mail.html_present or mail.structured_attachment) and texts:
        mail.display_text = "\n\n".join(displays)
    mail.current_text = mail.text
    if re.search(
        r"(?m)^\s*>|^-{2,}\s*(?:original|forwarded)|^On .+wrote:|^.*писал\(а\):", mail.text, re.IGNORECASE
    ):
        mail.problems.append("неоднозначная граница цитирования")
    return mail


def parse_eml(raw: bytes, provider_id="fixture", labels=None, received_ms=0) -> Mail:
    """локальные fixtures и dry-run используют тот же gmail-payload parser."""
    message = BytesParser(policy=policy.default).parsebytes(raw)

    def payload(part):
        result = {
            "mimeType": part.get_content_type(),
            "filename": part.get_filename() or "",
            "headers": [{"name": k, "value": str(v)} for k, v in part.items()],
        }
        if part.get_content_type() == "message/rfc822":
            nested = part.get_payload()
            data = b"\n".join(x.as_bytes() for x in nested) if isinstance(nested, list) else part.as_bytes()
        elif part.is_multipart():
            result["parts"] = [payload(x) for x in part.iter_parts()]
            return result
        else:
            data = part.get_payload(decode=True) or b""
        result["body"] = {"size": len(data), "data": base64.urlsafe_b64encode(data).decode()}
        return result

    mail = parse_gmail(
        {
            "id": provider_id,
            "internalDate": received_ms,
            "labelIds": labels or ["INBOX"],
            "payload": payload(message),
        }
    )
    if any(part.defects for part in message.walk()):
        mail.problems.append("дефекты mime")
    return mail
