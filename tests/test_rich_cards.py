import pytest
from aiogram.types import Update
from pydantic_core import PydanticSerializationError
from sqlalchemy import select

from mail_telegram_bot.db import Event, Job, Setting
from mail_telegram_bot.runtime import persist_updates


async def test_callback_routing_does_not_serialize_message_tree(service):
    event = Update.model_validate({
        "update_id": 500,
        "callback_query": {
            "id": "callback", "from": {"id": 123456, "first_name": "owner", "is_bot": False},
            "chat_instance": "test", "data": "short-persisted-token",
            "message": {
                "message_id": 7, "date": 1, "from": {"id": 777, "first_name": "bot", "is_bot": True},
                "chat": {"id": 123456, "type": "private"},
                "text": "private message must not enter callback event storage",
                "unsupported_nested_extension": object(),
            },
        },
    })
    # Same failure class observed in Railway at persist_updates/model_dump.
    with pytest.raises(PydanticSerializationError):
        event.model_dump(mode="json", exclude_none=True, by_alias=True)
    assert await persist_updates(service.db, [event], service.config, 777) == 501
    async with service.db.sessions() as s:
        data = service.db.decrypt((await s.get(Event, 500)).cipher)
        assert data["callback_query"]["data"] == "short-persisted-token"
        assert "text" not in data["callback_query"]["message"]
        assert (await s.get(Setting, 1)).value["poll_offset"] == 501
        assert await s.scalar(select(Job).where(Job.key == "event:500"))
