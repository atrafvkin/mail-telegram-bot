"""Local resolution is independent of Gmail state and Telegram deletion."""

from datetime import timedelta

from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError
from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert

from .db import (
    Action,
    Callback,
    CleanupTarget,
    Event,
    Job,
    Message,
    Part,
    Resolution,
    SenderRule,
    Setting,
    enqueue,
    lock_message,
    lock_sender,
    now,
    uid,
)

REVIEW_RESULT = "Разобрано в режиме проверки. Почта не изменена"
DONE_MARK = "✓ Разобрано"


async def result_menu(s, key, value):
    buttons = []
    for label, command in (
        ("Последние действия", "actions"),
        ("Неразобранные письма", "unresolved"),
        ("Меню", "menu"),
    ):
        cb = Callback(id=uid(), command=command)
        s.add(cb)
        buttons.append((label, cb.id))
    await enqueue(
        s,
        "triage-menu:" + key,
        "notice",
        "menu",
        {"text": value, "rows": [buttons[:2], buttons[2:]]},
        automatic=False,
    )


async def add_targets(s, resolution, owner_chat_id):
    parts = (
        await s.scalars(
            select(Part).where(
                Part.message_id == resolution.message_id,
                Part.generation <= resolution.generation,
                Part.telegram_id.is_not(None),
            )
        )
    ).all()
    for part in parts:
        if part.telegram_chat_id != owner_chat_id:
            continue
        await s.execute(
            insert(CleanupTarget)
            .values(
                id=uid(),
                resolution_id=resolution.id,
                message_id=resolution.message_id,
                generation=part.generation,
                chat_id=part.telegram_chat_id,
                telegram_id=part.telegram_id,
                telegram_date=part.telegram_date,
                kind=part.kind.removeprefix("retired_"),
                position=part.position,
                state="pending",
            )
            .on_conflict_do_nothing(index_elements=["chat_id", "telegram_id"])
        )
    await enqueue(
        s,
        "cleanup:" + resolution.id,
        "cleanup",
        "cleanup",
        {"resolution_id": resolution.id, "message_id": resolution.message_id},
        automatic=False,
    )
    # A late confirmed send may arrive after an earlier empty cleanup completed.
    cleanup = await s.scalar(select(Job).where(Job.key == "cleanup:" + resolution.id).with_for_update())
    if cleanup.state == "done" and await s.scalar(
        select(CleanupTarget.id)
        .where(CleanupTarget.resolution_id == resolution.id, CleanupTarget.state == "pending")
        .limit(1)
    ):
        cleanup.state, cleanup.available, cleanup.attempts = "ready", now(), 0


async def sent_part(s, message, part, telegram_id, owner_chat_id):
    part.telegram_id, part.telegram_chat_id = int(telegram_id), owner_chat_id
    part.telegram_date = getattr(telegram_id, "date", None)
    # Includes a send that finished after the resolution was committed, or after undo began.
    resolution = await s.scalar(
        select(Resolution)
        .where(
            Resolution.message_id == message.id,
            Resolution.generation >= part.generation,
            Resolution.closed_at.is_not(None),
        )
        .order_by(Resolution.generation)
        .limit(1)
    )
    if resolution:
        await s.flush()
        await add_targets(s, resolution, owner_chat_id)


def rule_value(rule):
    return (
        {k: getattr(rule, k) for k in ("id", "sender", "action", "enabled", "unsubscribe", "version")}
        if rule
        else {}
    )


class Triage:
    def __init__(self, service):
        self.service, self.db, self.config = service, service.db, service.config

    async def perform(self, job):
        mid = job.payload["message_id"]
        async with self.db.engine.begin() as conn:
            if not await conn.scalar(
                text("select pg_try_advisory_xact_lock(hashtextextended(:key,0))"), {"key": "triage:" + mid}
            ):
                return False
            async with self.db.sessions.begin() as s:
                await lock_message(s, mid)
                message = await s.get(Message, mid, with_for_update=True)
                resolution = await s.scalar(select(Resolution).where(Resolution.key == job.key))
                if not resolution:
                    if message.triage_state != "open" or (
                        job.payload.get("revision") is not None
                        and job.payload["revision"] != message.revision
                    ):
                        await result_menu(
                            s,
                            job.id,
                            "это письмо уже разобрано или действие выполняется. актуальное состояние доступно в последних действиях.",
                        )
                        return True
                    resolution = Resolution(
                        id=uid(),
                        key=job.key,
                        message_id=mid,
                        generation=message.generation,
                        kind=job.payload["kind"],
                        mode=(await s.get(Setting, 1)).value["mode"],
                    )
                    s.add(resolution)
                    await s.flush()
                    message.triage_state, message.resolution_id = "processing", resolution.id
                    message.pending_rule = {}
                if resolution.state in {"closed", "undone", "stale"}:
                    return True
                if resolution.kind.startswith("ALWAYS_") and not resolution.rule_after:
                    if not message.sender:
                        raise ValueError("неоднозначный адрес отправителя")
                    await lock_sender(s, message.sender)
                    rule = await s.scalar(
                        select(SenderRule).where(
                            SenderRule.account_id == message.account_id, SenderRule.sender == message.sender
                        )
                    )
                    resolution.rule_before = rule_value(rule)
                    if rule is None:
                        rule = SenderRule(
                            id=uid(), account_id=message.account_id, sender=message.sender, version=1
                        )
                        s.add(rule)
                    else:
                        rule.version += 1
                    rule.action, rule.enabled = resolution.kind.removeprefix("ALWAYS_"), True
                    await s.flush()
                    resolution.rule_after = rule_value(rule)
                rid, kind, mode = resolution.id, resolution.kind.removeprefix("ALWAYS_"), resolution.mode
            result = await self.service.actions.perform(
                mid,
                kind,
                "triage:" + rid,
                expected_revision=job.payload.get("revision"),
                review_only=mode == "review",
            )
            if result == "paused":
                return False
            async with self.db.sessions.begin() as s:
                await lock_message(s, mid)
                message = await s.get(Message, mid, with_for_update=True)
                resolution = await s.get(Resolution, rid, with_for_update=True)
                action = await s.scalar(select(Action).where(Action.key == "triage:" + rid))
                resolution.action_id = action.id if action else None
                resolution.mail_state = result
                if result not in {"done", "review"}:
                    resolution.state = "stale"
                    resolution.result = "действие не завершено: состояние письма изменилось. карточка сохранена; проверьте и повторите выбор."
                    message.triage_state, message.resolution_id = "open", None
                    message.operation_status = resolution.result
                    await enqueue(
                        s, "triage-stale:" + rid, "notice", "refresh", {"message_id": mid}, automatic=False
                    )
                    await result_menu(s, job.id, resolution.result)
                    return True
                resolution.mode = "review" if result == "review" else "live"
                resolution.state, resolution.closed_at = "closed", now()
                resolution.result = (
                    REVIEW_RESULT if result == "review" else "✓ Разобрано. Действие с письмом выполнено"
                )
                if resolution.rule_after:
                    resolution.result += ". Правило точного отправителя сохранено"
                message.triage_state, message.operation_status = "closed", resolution.result
                message.revision += 1
                # Do not replace partial/uncertain delivery with a successful delivery state.
                await add_targets(s, resolution, self.config.owner_chat_id)
                await result_menu(s, job.id, resolution.result)
            return True

    async def cleanup(self, job):
        async with self.db.engine.begin() as conn:
            # Wait until any upload has recorded its real id before deleting the visible card.
            for prefix in ("delivery:", "card-edit:"):
                if not await conn.scalar(
                    text("select pg_try_advisory_xact_lock(hashtextextended(:key,0))"),
                    {"key": prefix + job.payload["message_id"]},
                ):
                    return False
            async with self.db.sessions() as s:
                target = await s.scalar(
                    select(CleanupTarget)
                    .where(
                        CleanupTarget.resolution_id == job.payload["resolution_id"],
                        CleanupTarget.state == "pending",
                    )
                    .order_by(CleanupTarget.position.desc(), CleanupTarget.id)
                    .limit(1)
                )
                if not target:
                    return True
                resolution = await s.get(Resolution, target.resolution_id)
                if target.chat_id != self.config.owner_chat_id or target.generation > resolution.generation:
                    raise ValueError("неподтверждённая цель очистки")
            state, problem = "deleted", None
            age_known = target.telegram_date is not None and now() - target.telegram_date >= timedelta(
                hours=48
            )
            try:
                if age_known:
                    state, problem = (
                        "retained_age",
                        "сообщению telegram не менее 48 часов; удалите его вручную",
                    )
                else:
                    await self.service.telegram.delete(target.telegram_id)
            except TelegramBadRequest as exc:
                detail = str(exc).lower()
                if "message to delete not found" in detail:
                    state = "absent"
                elif "message can't be deleted" in detail or "message can not be deleted" in detail:
                    state, problem = (
                        "retained_forbidden",
                        "telegram запретил удаление; точный возраст старой записи неизвестен, удалите вручную",
                    )
                else:
                    raise
            except TelegramForbiddenError:
                state, problem = (
                    "retained_forbidden",
                    "telegram запретил доступ к сообщению; требуется ручная очистка",
                )
            if state.startswith("retained"):
                caption = (
                    DONE_MARK
                    + "\n"
                    + (REVIEW_RESULT if resolution.mail_state == "review" else "действие с письмом выполнено")
                    + "\nстарое сообщение telegram можно удалить вручную."
                )
                try:
                    sent = await self.service.telegram.mark_resolved(target.telegram_id, target.kind, caption)
                    if getattr(sent, "date", None):
                        target.telegram_date = sent.date
                        if now() - sent.date >= timedelta(hours=48):
                            state, problem = (
                                "retained_age",
                                "сообщению telegram не менее 48 часов; удалите вручную",
                            )
                except (TelegramBadRequest, TelegramForbiddenError) as exc:
                    if "message to edit not found" in str(exc).lower():
                        state, problem = "absent", None
                    else:
                        # A permanent edit refusal is not a successful deletion.
                        problem = (problem or "") + "; компактная отметка недоступна"
            async with self.db.sessions.begin() as s:
                row = await s.get(CleanupTarget, target.id, with_for_update=True)
                row.state, row.problem = state, problem
                row.telegram_date = target.telegram_date
            return False

    async def undo_action(self, job):
        """Adapt the existing mail history to the same versioned restoration path."""
        async with self.db.sessions.begin() as s:
            action = await s.get(Action, job.payload["action_id"])
            if not action:
                return True
            await lock_message(s, action.message_id)
            resolution = await s.scalar(select(Resolution).where(Resolution.action_id == action.id))
            if not resolution:
                message = await s.get(Message, action.message_id, with_for_update=True)
                if message.resolution_id or action.state not in {"done", "undoing", "undone"}:
                    await result_menu(s, job.id, "отмена недоступна: проверьте последнее действие письма")
                    return True
                resolution = Resolution(
                    id=uid(),
                    key="undo-history:" + action.id,
                    message_id=message.id,
                    generation=message.generation,
                    kind=action.kind,
                    mode="live",
                    state="closed",
                    action_id=action.id,
                    mail_state="done",
                    closed_at=now(),
                )
                s.add(resolution)
                await s.flush()
                message.resolution_id, message.triage_state = resolution.id, "closed"
            rid = resolution.id
        job.payload = {**job.payload, "resolution_id": rid}
        return await self.undo(job)

    async def undo(self, job):
        rid = job.payload["resolution_id"]
        async with self.db.sessions() as s:
            resolution = await s.get(Resolution, rid)
            if not resolution:
                return True
            mid = resolution.message_id
        async with self.db.engine.begin() as conn:
            for key in ("triage:" + mid, "delivery:" + mid):
                if not await conn.scalar(
                    text("select pg_try_advisory_xact_lock(hashtextextended(:key,0))"), {"key": key}
                ):
                    return False
            async with self.db.sessions.begin() as s:
                await lock_message(s, mid)
                resolution = await s.get(Resolution, rid, with_for_update=True)
                message = await s.get(Message, mid, with_for_update=True)
                if resolution.state == "undone":
                    return True
                if resolution.state not in {"closed", "undoing"} or message.resolution_id != rid:
                    await result_menu(s, job.id, "отмена недоступна: у письма уже более позднее действие")
                    return True
                resolution.state = "undoing"
                action_id, mail_state = resolution.action_id, resolution.mail_state
            if mail_state == "done":
                async with self.db.sessions() as s:
                    action = await s.get(Action, action_id)
                    already_undone = action and action.state == "undone"
                # Gmail undo may have committed before the worker restarted.
                result = "отменено" if already_undone else await self.service.actions.undo(action_id)
                if result != "отменено":
                    async with self.db.sessions.begin() as s:
                        await result_menu(s, job.id, result)
                    return True
            async with self.db.sessions.begin() as s:
                await lock_message(s, mid)
                resolution = await s.get(Resolution, rid, with_for_update=True)
                message = await s.get(Message, mid, with_for_update=True)
                note = ""
                if resolution.rule_after:
                    await lock_sender(s, message.sender)
                    rule = await s.get(SenderRule, resolution.rule_after["id"], with_for_update=True)
                    if rule_value(rule) == resolution.rule_after:
                        before = resolution.rule_before
                        rule.version += 1
                        if before:
                            rule.action, rule.enabled, rule.unsubscribe = (
                                before["action"],
                                before["enabled"],
                                before["unsubscribe"],
                            )
                        else:
                            rule.enabled = False
                        note = "; изменение правила отменено"
                    else:
                        note = "; более позднее изменение правила сохранено"
                if mail_state == "review" and action_id:
                    (await s.get(Action, action_id, with_for_update=True)).state = "undone"
                await add_targets(s, resolution, self.config.owner_chat_id)
                parts = (await s.scalars(select(Part).where(Part.message_id == mid))).all()
                for part in parts:
                    if not part.kind.startswith("retired_"):
                        part.kind = "retired_" + part.kind
                    if part.state == "pending":
                        part.state = "cancelled"
                message.triage_state, message.resolution_id, message.resolved = "open", None, False
                message.pending_rule = {}
                message.generation += 1
                message.revision += 1
                message.started, message.card_id = False, None
                message.operation_status = "разбор отменён" + note
                resolution.state = "undone"
                await enqueue(
                    s,
                    "undo-deliver:" + rid,
                    "presentation",
                    "deliver",
                    {"message_id": mid, "force": True},
                    automatic=False,
                )
                await result_menu(
                    s, job.id, "разбор отменён; письмо возвращается одной новой карточкой" + note
                )
            return True

    async def migrate_history(self):
        """Only proved successful owner callback actions; never infer from UNREAD labels."""
        async with self.db.sessions.begin() as s:
            setting = await s.get(Setting, 1, with_for_update=True)
            if setting.value.get("triage_backfill_v1"):
                return
            messages = (await s.scalars(select(Message))).all()
            for message in messages:
                action = await s.scalar(
                    select(Action)
                    .where(Action.message_id == message.id, Action.automatic.is_(False))
                    .order_by(Action.created.desc())
                    .limit(1)
                )
                if (
                    not action
                    or action.state not in {"done", "review"}
                    or message.card_chat_id != self.config.owner_chat_id
                ):
                    continue
                if not action.key.startswith(("manual:", "sender-current:")):
                    continue
                command = await s.get(Job, action.key.split(":", 1)[1])
                if not command or not command.key.startswith("command:") or command.state != "done":
                    continue
                event = await s.get(Event, int(command.key.split(":", 1)[1]))
                if not event:
                    continue
                data = self.db.decrypt(event.cipher)
                callback = data.get("callback_query", {})
                origin = callback.get("message", {})
                if (
                    callback.get("from", {}).get("id") != self.config.owner_user_id
                    or origin.get("chat", {}).get("id") != self.config.owner_chat_id
                    or data.get("_bot_id") != setting.value.get("verified_bot")
                ):
                    continue
                revision = command.payload.get("revision")
                if revision is None or message.revision != revision + (action.state == "done"):
                    continue
                linked = await s.scalar(
                    select(Part.id).where(
                        Part.message_id == message.id,
                        Part.telegram_id == origin.get("message_id"),
                        Part.state == "sent",
                    )
                )
                if not linked:
                    continue
                resolution = Resolution(
                    id=uid(),
                    key="legacy:" + action.id,
                    message_id=message.id,
                    generation=message.generation,
                    kind=action.kind,
                    mode="review" if action.state == "review" else "live",
                    state="closed",
                    action_id=action.id,
                    mail_state=action.state,
                    closed_at=now(),
                    result=REVIEW_RESULT if action.state == "review" else DONE_MARK,
                )
                s.add(resolution)
                await s.flush()
                message.triage_state, message.resolution_id = "closed", resolution.id
                message.revision += 1
                await add_targets(s, resolution, self.config.owner_chat_id)
            # Repair the current keyboard on existing unresolved cards, without resending content.
            for message in messages:
                if (
                    message.triage_state == "open"
                    and message.card_id
                    and message.card_chat_id == self.config.owner_chat_id
                ):
                    await enqueue(
                        s,
                        "keyboard-v1:" + message.id,
                        "notice",
                        "repair_keyboard",
                        {"message_id": message.id},
                        automatic=False,
                    )
            setting.value = {**setting.value, "triage_backfill_v1": True}
