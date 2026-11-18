import asyncio

from sqlalchemy import select

from .db import Action, Message, SenderRule, Setting, lock_message, lock_sender, record_decision, uid
from .domain import Mail


def delta_for(kind, labels):
    labels = set(labels)
    if kind == "KEEP":
        return {"add": list({"INBOX"} - labels), "remove": sorted({"UNREAD", "SPAM"} & labels)}
    if kind == "ARCHIVE":
        return {"add": [], "remove": sorted({"INBOX", "UNREAD"} & labels)}
    if kind == "TRASH":
        return {"add": list({"TRASH"} - labels), "remove": sorted({"INBOX"} & labels)}
    raise ValueError("неизвестное действие")


def applied(delta, labels):
    return set(delta["add"]) <= set(labels) and not set(delta["remove"]) & set(labels)


class Actions:
    def __init__(self, db, provider, engine=None):
        self.db, self.provider, self.engine = db, provider, engine

    async def may_mutate(self, settings, message, automatic=False):
        return settings["mode"] == "live"

    async def set_sender(self, sender, action, unsubscribe=None):
        async with self.db.sessions.begin() as s:
            await lock_sender(s, sender)
            rule = await s.scalar(
                select(SenderRule).where(SenderRule.account_id == 1, SenderRule.sender == sender)
            )
            if rule is None:
                rule = SenderRule(id=uid(), sender=sender, action=action if action != "OFF" else "SHOW")
                s.add(rule)
            else:
                rule.version += 1
            rule.enabled = action != "OFF"
            if action != "OFF":
                rule.action = action
            if unsubscribe is not None:
                rule.unsubscribe = unsubscribe
            await s.flush()
            return rule.id

    async def perform(
        self,
        message_id,
        kind,
        key,
        automatic=False,
        expected_revision=None,
        rule_guard=False,
        review_only=False,
    ):
        # Persist intent before network mutation, then reconcile ambiguous outcomes on retry.
        async with self.db.sessions.begin() as s:
            await lock_message(s, message_id)
            settings = (await s.get(Setting, 1)).value
            message = await s.get(Message, message_id, with_for_update=True)
            action = await s.scalar(select(Action).where(Action.key == key))
            if action and action.state in {"done", "review", "stale", "undone", "superseded"}:
                return action.state
            if automatic and message.triage_state != "open":
                return "superseded"
            if automatic and settings["paused"]:
                return "paused"
            current = await self.provider.state(message.provider_id)
            if action is None:
                action = Action(
                    id=uid(),
                    key=key,
                    message_id=message_id,
                    kind=kind,
                    automatic=automatic,
                    before=current,
                    delta=delta_for(kind, current["labels"]),
                )
                s.add(action)
                if review_only or not await self.may_mutate(settings, message, automatic):
                    action.state = "review"
                    message.processing = "review"
                    return "review"
                if (
                    expected_revision is not None
                    and message.revision != expected_revision
                    or "TRASH" in current["labels"]
                    and kind != "TRASH"
                    or not automatic
                    and (
                        current["history_id"] != message.history_id
                        or set(current["labels"]) != set(message.labels)
                    )
                ):
                    action.state = "stale"
                    action.problem = (
                        "письмо изменилось в почте; проверьте актуальные метки и повторите действие"
                    )
                    message.labels, message.history_id = current["labels"], current["history_id"]
                    message.revision += 1
                    return "stale"
            action_id = action.id
        async with self.db.sessions.begin() as s:
            await lock_message(s, message_id)
            settings = (await s.get(Setting, 1)).value
            action = await s.get(Action, action_id, with_for_update=True)
            message = await s.get(Message, message_id, with_for_update=True)
            if not await self.may_mutate(settings, message, automatic) or automatic and settings["paused"]:
                return "paused"
            if action.state == "done":
                return "done"
            current = await self.provider.state(message.provider_id)
            if applied(action.delta, current["labels"]):
                result = current
            elif current != action.before:
                action.state = "stale"
                action.problem = "состояние изменилось после подготовки операции"
                message.labels, message.history_id = current["labels"], current["history_id"]
                message.revision += 1
                return "stale"
            else:
                if rule_guard:
                    await lock_sender(s, message.sender)
                    rule = await s.scalar(
                        select(SenderRule).where(
                            SenderRule.account_id == 1, SenderRule.sender == message.sender
                        )
                    )
                    mail = Mail.from_dict(self.db.decrypt(message.content_cipher))
                    mail.labels = current["labels"]
                    decision = await asyncio.to_thread(
                        self.engine.decide, mail, rule.as_rule() if rule else None
                    )
                    record_decision(s, message, decision)
                    if decision.action != kind or decision.deliver:
                        action.state = "superseded"
                        return "superseded"
                if kind == "TRASH":
                    result = await self.provider.trash(message.provider_id)
                else:
                    result = await self.provider.modify(
                        message.provider_id, action.delta["add"], action.delta["remove"]
                    )
            if not applied(action.delta, result["labels"]):
                raise RuntimeError("api не подтвердил изменение меток")
            action.after = result
            # Record actual delta: Gmail trash may modify more system labels.
            touched = {"TRASH", "INBOX", "SPAM"} if kind == "TRASH" else {"UNREAD", "INBOX", "SPAM"}
            action.delta = {
                "add": sorted((set(result["labels"]) - set(action.before["labels"])) & touched),
                "remove": sorted((set(action.before["labels"]) - set(result["labels"])) & touched),
            }
            action.state = "done"
            message.labels, message.history_id = result["labels"], result["history_id"]
            message.processing = {"TRASH": "trashed", "ARCHIVE": "archived", "KEEP": "kept"}[kind]
            message.resolved = True
            message.revision += 1
            return "done"

    async def undo(self, action_id):
        async with self.db.sessions.begin() as s:
            action = await s.get(Action, action_id)
            if not action or action.state not in {"done", "undoing"}:
                return "отмена недоступна"
            await lock_message(s, action.message_id)
            settings = (await s.get(Setting, 1)).value
            message = await s.get(Message, action.message_id, with_for_update=True)
            if not await self.may_mutate(settings, message):
                return "режим проверки: почта не изменена"
            current = await self.provider.state(message.provider_id)
            if action.state == "undoing":
                inverse = {"add": action.delta["remove"], "remove": action.delta["add"]}
                if applied(inverse, current["labels"]):
                    action.state = "undone"
                    message.labels, message.history_id = current["labels"], current["history_id"]
                    return "отменено"
            if current != action.after:
                return "отмена остановлена: после операции письмо изменялось; поздние изменения сохранены"
            action.state = "undoing"
            message_id, provider_id, delta = message.id, message.provider_id, action.delta
        async with self.db.sessions.begin() as s:
            await lock_message(s, message_id)
            action = await s.get(Action, action_id, with_for_update=True)
            message = await s.get(Message, message_id, with_for_update=True)
            settings = (await s.get(Setting, 1)).value
            if not await self.may_mutate(settings, message):
                return "режим проверки: почта не изменена"
            current = await self.provider.state(provider_id)
            if current != action.after:
                return "отмена остановлена: состояние изменилось"
            if "TRASH" in delta["add"]:
                await self.provider.untrash(provider_id)
            result = await self.provider.modify(provider_id, delta["remove"], delta["add"])
            action.state = "undone"
            message = await s.get(Message, message_id, with_for_update=True)
            message.labels, message.history_id = result["labels"], result["history_id"]
            message.processing, message.resolved = "restored", False
            message.revision += 1
            return "отменено"
