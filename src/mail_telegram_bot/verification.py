"""явные проверки подключения; обычный runtime не создаёт разрешение на тестовые изменения."""

from email.utils import getaddresses
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert

from .actions import Actions
from .db import Account, Action, Event, Message, Setting, enqueue, lock_message, uid
from .telegram import authorized


async def verify_owner(service, stored=False):
    bot = service.telegram.bot
    config = service.config
    identity = await bot.get_me()
    chat = await bot.get_chat(config.owner_chat_id)
    if chat.type != "private" or chat.id != config.owner_user_id or identity.id == config.owner_user_id:
        raise ValueError("нужен личный чат независимо установленного владельца")
    if stored:
        async with service.db.sessions() as s:
            events = list((await s.scalars(select(Event).order_by(Event.id.desc()).limit(1000))).all())
        candidates = [service.db.decrypt(event.cipher) for event in events]
        candidates = [event for event in candidates if event.get("_bot_id") == identity.id]
    else:
        updates = await bot.get_updates(timeout=0, request_timeout=15, allowed_updates=["message"])
        candidates = [update.model_dump(mode="json", by_alias=True) for update in updates]
    if not any(
        event.get("message", {}).get("text") == "/start"
        and authorized(event, config.owner_user_id, config.owner_chat_id)
        for event in candidates
    ):
        raise ValueError("нет /start от настроенного владельца; повторите /start")
    async with service.db.sessions.begin() as s:
        setting = await s.get(Setting, 1, with_for_update=True)
        setting.value = {
            **setting.value,
            "verified_owner": config.owner_user_id,
            "verified_chat": config.owner_chat_id,
            "verified_bot": identity.id,
        }
    return {"owner_verified": True, "username": identity.username, "owner_id": chat.id}


async def load_one(service, provider_id):
    """загрузить один явно выбранный id, не затрагивая cursor/start_ms/scan."""
    settings = await service.db.settings()
    if settings["mode"] != "review":
        raise ValueError("одиночная проверка доступна только в review")
    async with service.db.sessions() as s:
        account = await s.get(Account, 1)
        email = account.email
    if not email or (await service.provider.profile())["emailAddress"] != email:
        raise ValueError("gmail аккаунт не подтверждён")
    mail = await service.provider.get(provider_id)
    async with service.db.sessions.begin() as s:
        await s.execute(insert(Message).values(id=uid(), provider_id=provider_id).on_conflict_do_nothing())
        message = await s.scalar(
            select(Message).where(Message.account_id == 1, Message.provider_id == provider_id)
        )
        await lock_message(s, message.id)
        if not message.started:
            message.sender, message.received_ms = mail.sender, mail.received_ms
            message.labels, message.history_id = mail.labels, mail.history_id
            if not message.original_labels:
                message.original_labels = mail.labels
            message.content_cipher = service.db.encrypt(mail.to_dict())
            message.processing = "review"
        return message.id


async def stage_review(service, provider_id):
    settings = await service.db.settings()
    config = service.config
    identity = await service.telegram.bot.get_me()
    if (
        settings.get("verified_owner") != config.owner_user_id
        or settings.get("verified_chat") != config.owner_chat_id
        or settings.get("verified_bot") != identity.id
    ):
        raise ValueError("сначала выполните verify-owner")
    message_id = await load_one(service, provider_id)
    async with service.db.sessions.begin() as s:
        # Stable key + the existing delivery ledger prevent ordinary duplicate sends.
        await enqueue(
            s, "review-one:" + message_id, "delivery", "deliver", {"message_id": message_id, "force": True}
        )
    return {"message_id": message_id, "queued": True}


class ControlledActions(Actions):
    """разрешение живёт только в локальном cli и только для служебного письма самому себе."""

    def __init__(self, db, provider, provider_id, email, marker):
        super().__init__(db, provider)
        self.provider_id, self.email = provider_id, email
        self.subject = "[mailbot service test " + str(UUID(marker)) + "]"

    async def may_mutate(self, settings, message, automatic=False):
        if automatic or settings["mode"] != "review" or message.provider_id != self.provider_id:
            raise ValueError("выход за границы служебного теста")
        mail = await self.provider.get(self.provider_id)
        recipients = {addr for _, addr in getaddresses([mail.header("to")])}
        if mail.subject != self.subject or mail.sender != self.email or recipients != {self.email}:
            raise ValueError("не подтверждено служебное письмо самому себе")
        return True


async def test_actions(service, provider_id, marker):
    message_id = await load_one(service, provider_id)
    async with service.db.sessions() as s:
        email = (await s.get(Account, 1)).email
        message = await s.get(Message, message_id)
    actions = ControlledActions(service.db, service.provider, provider_id, email, marker)
    await actions.may_mutate(await service.db.settings(), message)
    outcomes = []
    for kind in ("ARCHIVE", "TRASH"):
        key = "service-test:" + str(UUID(marker)) + ":" + provider_id + ":" + kind
        result = await actions.perform(message_id, kind, key)
        async with service.db.sessions() as s:
            action = await s.scalar(select(Action).where(Action.key == key))
        if result == "done":
            if await actions.undo(action.id) != "отменено":
                raise ValueError("нужна проверка отмены служебного действия")
        elif result != "undone":
            raise ValueError("служебное действие не завершено")
        current = await service.provider.state(provider_id)
        if set(current["labels"]) != set(action.before["labels"]):
            raise ValueError("исходные метки служебного письма не восстановлены")
        outcomes.append({"action": kind.lower(), "undone": True, "labels_restored": True})
    return {"mode": (await service.db.settings())["mode"], "results": outcomes}
