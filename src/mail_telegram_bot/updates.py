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
        result["message"] = message_envelope(field(update, "message"), include_text=True)
    return result
