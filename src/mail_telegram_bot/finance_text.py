"""Financial input never decodes files, nested mail, or quoted correspondence."""

import base64
import re

from bs4 import BeautifulSoup


def current_text(value):
    lines = []
    for line in value.splitlines():
        if re.match(
            r"\s*(?:On .+wrote:|.*писал\(а\):|-{2,}\s*(?:original|forwarded|исходное)|Begin forwarded)",
            line,
            re.I,
        ):
            break
        if not line.lstrip().startswith(">"):
            lines.append(line)
    return "\n".join(lines).strip()


def financial_text(payload):
    def walk(part):
        mime = part.get("mimeType", "").lower()
        headers = {x["name"].lower(): x["value"] for x in part.get("headers", [])}
        if part.get("filename") or headers.get("content-disposition", "").lower().startswith("attachment"):
            return []
        if mime not in {"text/plain", "text/html"} and not mime.startswith("multipart/"):
            return []  # includes message/rfc822, regardless of whether it has child parts
        children = part.get("parts", [])
        if mime == "multipart/alternative":
            plain = next(
                (p for p in children if p.get("mimeType") == "text/plain" and not p.get("filename")), None
            )
            html = next(
                (p for p in children if p.get("mimeType") == "text/html" and not p.get("filename")), None
            )
            return walk(plain or html) if plain or html else []
        if children:
            return [value for child in children for value in walk(child)]
        body = part.get("body", {})
        if body.get("attachmentId") or "data" not in body:
            return []  # even an externally stored text MIME file is not downloaded
        raw = body["data"]
        charset = re.search(r'charset\s*=\s*["\']?([^\s;"\']+)', headers.get("content-type", ""), re.I)
        try:
            value = base64.urlsafe_b64decode(raw + "=" * (-len(raw) % 4)).decode(
                charset[1] if charset else "utf-8"
            )
        except (ValueError, LookupError, UnicodeError):
            return []
        if mime == "text/html":
            soup = BeautifulSoup(value, "html.parser")
            for element in reversed(
                soup.select("script, style, head, blockquote, .gmail_quote, .yahoo_quoted, [hidden]")
            ):
                element.decompose()
            # Children first: decomposing a parent invalidates its descendants' attributes.
            for element in reversed(soup.select("[style]")):
                if re.search(
                    r"(?:display\s*:\s*none|visibility\s*:\s*hidden)", element.get("style", ""), re.I
                ):
                    element.decompose()
            value = soup.get_text("\n")
        return [current_text(value)]

    return "\n\n".join(walk(payload))


def candidate(subject, body):
    return bool(
        re.search(
            r"invoice|receipt|payment|paid|charge|billing|refund|subscription|renew|membership|purchase|"
            r"подпис|оплат|плат[её]ж|списан|сч[её]т|квитанц|чек\b|возврат|продлен|продлён|тариф|"
            r"купили|куплен|покупк|abonnement|paiement|rechnung|zahlung|suscripci|factura|fatura|pagamento|pagado|pago|recibo|renovaci|"
            r"(?:usd|eur|rub|gbp|aed|руб\.?|[$€£₽])\s*\d|\d\s*(?:usd|eur|rub|gbp|aed|руб\.?|[$€£₽])",
            subject + "\n" + body,
            re.I,
        )
    )
