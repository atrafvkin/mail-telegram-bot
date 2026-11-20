"""Persist only the routing envelope, never serialize a Telegram message tree."""


def field(value, name, default=None):
    if isinstance(value, dict):
        return value.get(name, default)
    return getattr(value, "from_user" if name == "from" else name, default)


def identity(value):
    return {"id": field(value, "id")}


def message_envelope(message, include_text=False):
    from datetime import datetime

    chat = field(message, "chat")
    result = {
        "message_id": field(message, "message_id"),
        "from": identity(field(message, "from")),
        "chat": {"id": field(chat, "id"), "type": field(chat, "type")},
    }
    date = field(message, "date")
    if date:
        result["date"] = int(date.timestamp()) if isinstance(date, datetime) else date
    if include_text:
        result["text"] = field(message, "text", "") or ""
    return result


def envelope(update):
    result = {"update_id": field(update, "update_id")}
    callback = field(update, "callback_query")
    if callback:
        result["callback_query"] = {
            "id": field(callback, "id"),
            "from": identity(field(callback, "from")),
            "data": field(callback, "data", "") or "",
            "message": message_envelope(field(callback, "message")),
        }
    elif field(update, "message"):
        message = field(update, "message")
        result["message"] = message_envelope(message, include_text=True)
        reply = field(message, "reply_to_message")
        reply_text = field(reply, "text", "") or ""
        command = result["message"]["text"].split(maxsplit=1)[0] if result["message"]["text"] else ""
        if (
            command.split("@")[0] in {"/check", "/report", "/subscription_report"}
            and len(reply_text) <= 4096
            and (
                reply_text == "новых писем нет"
                or reply_text.startswith(("результат проверки\n", "почта проверена · ", "подписки · "))
            )
        ):
            # Only the bounded service report, never a mail/reply tree or attachments.
            result["message"]["report_reply"] = message_envelope(reply, include_text=True)
    return result
