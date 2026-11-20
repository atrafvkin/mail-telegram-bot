from datetime import UTC, datetime
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from sqlalchemy import func, select, update

from .config import schedule_times
from .db import (
    Action,
    Bulk,
    Callback,
    CleanupTarget,
    Event,
    Job,
    Message,
    Part,
    Resolution,
    Run,
    SenderRule,
    Setting,
    Trust,
    enqueue,
    now,
    uid,
)
from .finance_ui import FinanceUI
from .schedule import next_check
from .telegram import authorized

MENU = [
    [("проверить сейчас", "check"), ("неразобранные письма", "unresolved")],
    [("отфильтрованные", "filtered"), ("правила отправителей", "rules")],
    [("отписки", "unsubscribes"), ("последние действия", "actions")],
    [("настройки", "settings"), ("пауза / возобновить", "pause_menu")],
    [("подписки", "subscriptions")],
]


class UI:
    def __init__(self, service):
        self.service, self.db, self.config = service, service.db, service.config
        self.finance = FinanceUI(service)

    async def button(self, s, label, command, payload=None):
        cb = Callback(id=uid(), command=command, payload=payload or {})
        s.add(cb)
        return label, cb.id

    async def navigation(self, s, back="menu", payload=None):
        return [await self.button(s, "назад", back, payload), await self.button(s, "меню", "menu")]

    async def emit(self, s, key, text, rows=None):
        await enqueue(s, "ui:" + key, "notice", "menu", {"text": text, "rows": rows})

    async def event(self, job):
        async with self.db.sessions.begin() as s:
            event = await s.get(Event, job.payload["event_id"])
            data = self.db.decrypt(event.cipher)
            if not authorized(data, self.config.owner_user_id, self.config.owner_chat_id):
                return True
            if data.get("_source_rejected"):
                await self.emit(
                    s,
                    job.id,
                    "карточка не подтверждена: надёжной связи с письмом нет. действие не выполнено. /start",
                )
                return True
            if "callback_query" in data:
                callback_data = data["callback_query"].get("data", "")
                cb = await s.get(Callback, callback_data, with_for_update=True)
                if not cb:
                    await self.emit(
                        s, job.id, "кнопка устарела: надёжной связи с письмом нет. откройте /start."
                    )
                    return True
                if cb.message_id:
                    message = await s.get(Message, cb.message_id, with_for_update=True)
                    origin_id = data["callback_query"].get("message", {}).get("message_id")
                    linked_part = await s.scalar(
                        select(Part)
                        .where(
                            Part.message_id == cb.message_id,
                            Part.telegram_id == origin_id,
                            Part.kind.in_(["card", "rich", "retired_card", "retired_rich"]),
                            Part.state == "sent",
                        )
                        .limit(1)
                    )
                    if (
                        not message
                        or message.card_chat_id not in {None, self.config.owner_chat_id}
                        or (message.card_id != origin_id and not linked_part)
                    ):
                        await self.emit(
                            s, job.id, "кнопка не соответствует сохранённой карточке. действие не выполнено."
                        )
                        return True
                    timestamp = data["callback_query"].get("message", {}).get("date")
                    if linked_part and isinstance(timestamp, (int, float)) and timestamp > 0:
                        linked_part.telegram_date = datetime.fromtimestamp(timestamp, UTC)
                        linked_part.telegram_chat_id = self.config.owner_chat_id
                    if message.triage_state != "open":
                        cb.used = True
                        rows = [await self.navigation(s, "actions")]
                        if message.triage_state == "processing":
                            rows.insert(0, [await self.button(s, "повторить незавершённые задачи", "retry")])
                        await self.emit(
                            s,
                            job.id,
                            message.operation_status
                            or "действие выполняется. состояние и отмена доступны в последних действиях.",
                            rows,
                        )
                        return True
                    if linked_part and linked_part.generation != message.generation:
                        await self.emit(s, job.id, "это старая версия карточки; новая карточка не изменена.")
                        return True
                    if cb.command == "set_rule" and cb.payload.get(
                        "confirmation"
                    ) != message.pending_rule.get("token"):
                        await enqueue(
                            s,
                            "old-confirmation:" + job.id,
                            "notice",
                            "refresh",
                            {"message_id": message.id},
                            automatic=False,
                        )
                        cb.used = True
                        return True
                    if cb.used and cb.command not in {"ALWAYS_ARCHIVE", "ALWAYS_TRASH"}:
                        await self.emit(
                            s,
                            job.id,
                            "это нажатие уже обработано. "
                            + (message.operation_status or "результат обновляется в карточке."),
                        )
                        await enqueue(
                            s, "repeat-card:" + job.id, "notice", "refresh", {"message_id": message.id}
                        )
                        return True
                    if not message or cb.revision != message.revision:
                        await self.emit(s, job.id, "карточка устарела. актуальное состояние обновляется.")
                        if message:
                            await enqueue(
                                s, "stale-card:" + job.id, "notice", "refresh", {"message_id": message.id}
                            )
                        cb.used = True
                        return True
                    if message.card_chat_id is None:
                        message.card_chat_id = self.config.owner_chat_id
                elif cb.used:
                    await self.emit(
                        s, job.id, "это действие уже обработано. откройте /start для нового меню."
                    )
                    return True
                cb.used = True
                payload = {**cb.payload}
                if cb.message_id:
                    payload.update(message_id=cb.message_id, revision=cb.revision)
                command = cb.command
            else:
                raw = data["message"].get("text", "").strip()
                pieces = raw.split(maxsplit=1)
                command = pieces[0].removeprefix("/").split("@")[0].lower() if pieces else "menu"
                command = {"start": "menu", "help": "menu", "проверить сейчас": "check"}.get(command, command)
                payload = {"argument": pieces[1] if len(pieces) > 1 else ""}
                editing = (await s.get(Setting, 1)).value.get("finance_edit")
                if editing and raw and not raw.startswith("/"):
                    await enqueue(
                        s,
                        "command:" + str(event.id),
                        "ui",
                        "command",
                        {"command": "fin_edit_save", "argument": raw},
                    )
                    return True
                if data["message"].get("report_reply"):
                    await enqueue(
                        s,
                        "report-observe:" + str(event.id),
                        "notice",
                        "finance_observe" if command == "subscription_report" else "report_observe",
                        {"event_id": event.id},
                    )
                    if command in {"report", "subscription_report"}:
                        return True
                if command not in {
                    "menu",
                    "check",
                    "unresolved",
                    "filtered",
                    "rules",
                    "unsubscribes",
                    "actions",
                    "settings",
                    "pause",
                    "resume",
                    "schedule",
                    "timezone",
                    "mode",
                    "retry",
                    "subscriptions",
                }:
                    command = "menu"
            await enqueue(s, "command:" + str(event.id), "ui", "command", {"command": command, **payload})
        return True

    async def command(self, job):
        command, payload = job.payload["command"], job.payload
        if command == "subscriptions" or command.startswith("fin_"):
            return await self.finance.command(job, self)
        if command in {"ALWAYS_ARCHIVE", "ALWAYS_TRASH", "cancel_rule"}:
            return await self.service.delivery.confirmation(
                payload, command.removeprefix("ALWAYS_") if command != "cancel_rule" else None
            )
        if command in {"KEEP", "ARCHIVE", "TRASH"}:
            async with self.db.sessions.begin() as s:
                await enqueue(
                    s,
                    "manual:" + job.id,
                    "actions",
                    "action",
                    {"message_id": payload["message_id"], "kind": command, "revision": payload["revision"]},
                )
            return True
        if command == "check":
            run_id = await self.service.sync.request()
            async with self.db.sessions.begin() as s:
                await self.emit(
                    s,
                    job.id,
                    "проверка записана в очередь" if run_id else "проверки на паузе; сначала возобновите",
                )
            return True
        if command == "undo_triage":
            return await self.service.triage.undo(job)
        if command == "undo":
            return await self.service.triage.undo_action(job)
        if command == "set_rule" and payload.get("message_id") and payload["action"] in {"ARCHIVE", "TRASH"}:
            async with self.db.sessions.begin() as s:
                message = await s.get(Message, payload["message_id"], with_for_update=True)
                if not payload.get("confirmation") or payload["confirmation"] != message.pending_rule.get(
                    "token"
                ):
                    await enqueue(
                        s,
                        "expired-confirm:" + job.id,
                        "notice",
                        "refresh",
                        {"message_id": message.id},
                        automatic=False,
                    )
                    return True
                await enqueue(
                    s,
                    "manual-rule:" + job.id,
                    "actions",
                    "action",
                    {
                        "message_id": payload["message_id"],
                        "kind": "ALWAYS_" + payload["action"],
                        "revision": payload.get("revision"),
                    },
                    automatic=False,
                )
            return True
        if command == "set_rule":
            sender, action = payload["sender"], payload["action"]
            rule_id = await self.service.actions.set_sender(sender, action, payload.get("unsubscribe"))
            async with self.db.sessions.begin() as s:
                if payload.get("message_id") and action in {"ARCHIVE", "TRASH"}:
                    await enqueue(
                        s,
                        "sender-current:" + job.id,
                        "actions",
                        "action",
                        {
                            "message_id": payload["message_id"],
                            "kind": action,
                            "revision": payload.get("revision"),
                        },
                    )
                rows = [
                    [
                        await self.button(
                            s, "отключить правило", "set_rule", {"sender": sender, "action": "OFF"}
                        )
                    ],
                    [await self.button(s, "управлять правилом", "rule", {"rule_id": rule_id})],
                    await self.navigation(s, "rules"),
                ]
                await self.emit(
                    s,
                    job.id,
                    f"правило {'отключено' if action == 'OFF' else 'сохранено'}. точный адрес: {sender}\nдействие: {action.lower()}\n"
                    "область: текущий аккаунт, новые письма и ещё не начатые доставки; включая коды и вложения.\n"
                    + (
                        "режим проверки: сейчас почта не изменена. правило применяется к почте только в live."
                        if (await s.get(Setting, 1)).value["mode"] == "review"
                        else "правило действует в live."
                    ),
                    rows,
                )
            return True
        async with self.db.sessions.begin() as s:
            if command == "menu":
                rows = [[await self.button(s, label, cmd) for label, cmd in row] for row in MENU]
                await self.emit(s, job.id, "почтовый помощник", rows)
            elif command in {"pause", "resume", "pause_menu", "schedule", "timezone", "mode", "settings"}:
                settings = await s.get(Setting, 1, with_for_update=True)
                value = dict(settings.value)
                argument = payload.get("argument", "")
                error = None
                if command == "pause_menu":
                    rows = [
                        [
                            await self.button(
                                s,
                                "возобновить" if value["paused"] else "пауза",
                                "resume" if value["paused"] else "pause",
                            )
                        ],
                        await self.navigation(s),
                    ]
                    await self.emit(s, job.id, f"пауза: {value['paused']}", rows)
                    return True
                try:
                    if command in {"pause", "resume"}:
                        value["paused"] = command == "pause"
                    elif command == "schedule":
                        value["schedule"] = ",".join(schedule_times(argument))
                    elif command == "timezone":
                        ZoneInfo(argument)
                        value["timezone"] = argument
                    elif command == "mode":
                        if argument not in {"live", "review"}:
                            raise ValueError("режим: /mode review или /mode live")
                        value["mode"] = argument
                except (ValueError, ZoneInfoNotFoundError):
                    error = "настройка не сохранена: проверьте значение"
                settings.value = value
                queue_size = await s.scalar(
                    select(func.count()).select_from(Job).where(Job.state.in_(["ready", "running"]))
                )
                failed = await s.scalar(select(func.count()).select_from(Job).where(Job.state == "failed"))
                rows = [[await self.button(s, "повторить ошибки", "retry")], await self.navigation(s)]
                await self.emit(
                    s,
                    job.id,
                    (error + "\n" if error else "")
                    + f"режим: {value['mode']}\nпауза: {value['paused']}\nрасписание: {value['schedule']}\n"
                    f"часовой пояс: {value['timezone']}\nпоследняя успешная проверка: {value['last_success']}\n"
                    f"следующая проверка: {next_check(value, now())}\n"
                    f"доступ: {value['access']}\nочередь: {queue_size}; ошибок: {failed}\n"
                    "/schedule 10:00,12:00,14:00,16:00,18:00,20:00,22:00\n/timezone Europe/Moscow\n/mode live: включить изменения почты\n"
                    "/mode review: проверять без изменений",
                    rows,
                )
            elif command == "retry":
                await self.service.finance.retry_failed(s)
                run_ids = select(Job.run_id).where(Job.state == "failed", Job.run_id.is_not(None))
                await s.execute(update(Run).where(Run.id.in_(run_ids)).values(state="processing"))
                await s.execute(
                    update(Job)
                    .where(Job.state == "failed")
                    .values(state="ready", attempts=0, available=now())
                )
                await self.emit(
                    s,
                    job.id,
                    "незавершённые задачи возвращены в очередь; успешно переданные файлы не повторяются",
                    [await self.navigation(s)],
                )
            elif command in {"unresolved", "filtered"}:
                offset = int(payload.get("offset", 0))
                query = select(Message).where(Message.account_id == 1)
                if command == "unresolved":
                    query = query.where(
                        Message.resolved.is_(False),
                        Message.triage_state == "open",
                        Message.processing.not_in(["excluded", "spam", "already_trash"]),
                    )
                else:
                    query = query.where(
                        Message.processing.in_(["spam", "trashed", "archived", "already_trash", "review"])
                    )
                messages = list(
                    (await s.scalars(query.order_by(Message.created.desc()).offset(offset).limit(9))).all()
                )
                rows, lines = [], []
                for message in messages[:8]:
                    lines.append(
                        f"{message.sender or message.provider_id}: {message.processing}; доставка: {message.delivery}; правило: {message.decision.get('rule_id', 'нет')}"
                        + (f"; {message.problem}" if message.problem else "")
                    )
                    rows.append(
                        [
                            await self.button(
                                s,
                                f"просмотреть {message.sender[:35] or message.provider_id}",
                                "view",
                                {"message_id": message.id},
                            )
                        ]
                    )
                if len(messages) > 8:
                    rows.append([await self.button(s, "дальше", command, {"offset": offset + 8})])
                if offset:
                    rows.append([await self.button(s, "предыдущие", command, {"offset": max(0, offset - 8)})])
                rows.append(await self.navigation(s))
                await self.emit(s, job.id, "\n".join(lines) or "писем в этом разделе нет", rows)
            elif command == "view":
                message = await s.get(Message, payload["message_id"], with_for_update=True)
                if message.triage_state != "open":
                    await self.emit(
                        s,
                        job.id,
                        "письмо разобрано; верните его через отмену в последних действиях.",
                        [await self.navigation(s, "actions")],
                    )
                elif message.delivery == "uncertain":
                    await self.emit(
                        s,
                        job.id,
                        "результат отправки не подтверждён. повтор остановлен, чтобы не создать дубль; нужна сверка в чате.",
                    )
                elif message.started and message.delivery not in {"complete", "not_required"}:
                    await enqueue(s, "redeliver:" + job.id, "delivery", "parts", {"message_id": message.id})
                    await self.emit(
                        s,
                        job.id,
                        "недоставленные части поставлены в очередь; переданные файлы не повторяются",
                    )
                else:
                    # Explicit request for this exact mail; keep old card bindings for callbacks.
                    parts = list((await s.scalars(select(Part).where(Part.message_id == message.id))).all())
                    for part in parts:
                        if not part.kind.startswith("retired_"):
                            part.kind = "retired_" + part.kind
                    message.started, message.card_id = False, None
                    message.generation += 1
                    message.revision += 1
                    await enqueue(
                        s, "view:" + job.id, "delivery", "deliver", {"message_id": message.id, "force": True}
                    )
                    await self.emit(
                        s, job.id, "это письмо поставлено в очередь новой карточки со всеми вложениями"
                    )
            elif command == "rules":
                offset = int(payload.get("offset", 0))
                rules = list(
                    (
                        await s.scalars(
                            select(SenderRule).order_by(SenderRule.sender).offset(offset).limit(9)
                        )
                    ).all()
                )
                rows = [
                    [
                        await self.button(
                            s,
                            f"{r.sender[:45]}: {r.action.lower() if r.enabled else 'выкл'}",
                            "rule",
                            {"rule_id": r.id},
                        )
                    ]
                    for r in rules[:8]
                ]
                if len(rules) > 8:
                    rows.append([await self.button(s, "дальше", "rules", {"offset": offset + 8})])
                rows.append(await self.navigation(s))
                await self.emit(
                    s, job.id, "правила точных отправителей" if rules else "личных правил пока нет", rows
                )
            elif command == "rule":
                rule = await s.get(SenderRule, payload["rule_id"])
                rows = [
                    [
                        await self.button(
                            s, action.lower(), "set_rule", {"sender": rule.sender, "action": action}
                        )
                        for action in ["SHOW", "ARCHIVE", "TRASH"]
                    ],
                    [
                        await self.button(
                            s, "отключить правило", "set_rule", {"sender": rule.sender, "action": "OFF"}
                        )
                    ],
                    [
                        await self.button(
                            s,
                            "отписка: " + ("выключить" if rule.unsubscribe else "разрешить"),
                            "set_rule",
                            {
                                "sender": rule.sender,
                                "action": rule.action if rule.enabled else "OFF",
                                "unsubscribe": not rule.unsubscribe,
                            },
                        )
                    ],
                ]
                if rule.action in {"ARCHIVE", "TRASH"} and rule.enabled:
                    rows.append(
                        [
                            await self.button(
                                s,
                                "применить к ранее полученным письмам",
                                "bulk_prepare",
                                {"rule_id": rule.id},
                            )
                        ]
                    )
                rows.append(await self.navigation(s, "rules"))
                await self.emit(
                    s,
                    job.id,
                    f"адрес: {rule.sender}\nдействие: {rule.action.lower()}\nвключено: {rule.enabled}\n"
                    f"версия: {rule.version}\nотписка: {rule.unsubscribe}\nвключает коды и вложения; архив старых писем не меняется автоматически",
                    rows,
                )
            elif command == "bulk_prepare":
                rule = await s.get(SenderRule, payload["rule_id"])
                if not await s.get(Bulk, job.id):
                    s.add(
                        Bulk(
                            id=job.id,
                            sender=rule.sender,
                            action=rule.action,
                            before_ms=int(now().timestamp() * 1000),
                        )
                    )
                    await s.flush()
                    await enqueue(s, "bulk-scan:" + job.id, "bulk", "bulk_scan", {"bulk_id": job.id})
                await self.emit(s, job.id, "готовлю точный список ранее полученных писем; изменений пока нет")
            elif command == "bulk_confirm":
                bulk = await s.get(Bulk, payload["bulk_id"], with_for_update=True)
                if bulk.state == "preview":
                    bulk.state = "applying"
                    await enqueue(s, "bulk-apply:" + bulk.id, "bulk", "bulk_apply", {"bulk_id": bulk.id})
                await self.emit(s, job.id, "запуск по зафиксированному набору записан в очередь")
            elif command == "actions":
                settings = (await s.get(Setting, 1)).value
                offset = int(payload.get("offset", 0))
                resolutions = list(
                    (
                        await s.scalars(
                            select(Resolution).order_by(Resolution.created.desc()).offset(offset).limit(5)
                        )
                    ).all()
                )
                lines, rows = [], []
                for resolution in resolutions[:4]:
                    message = await s.get(Message, resolution.message_id)
                    targets = (
                        await s.scalars(
                            select(CleanupTarget).where(CleanupTarget.resolution_id == resolution.id)
                        )
                    ).all()
                    cleanup_names = {
                        "deleted": "удалено",
                        "absent": "уже отсутствовало",
                        "pending": "ожидает очистки",
                        "retained_age": "старше 48 часов",
                        "retained_forbidden": "удаление запрещено",
                    }
                    counts = "; ".join(
                        f"{cleanup_names.get(state, state)}: {sum(t.state == state for t in targets)}"
                        for state in sorted({t.state for t in targets})
                    )
                    mail = {
                        "review": "предпросмотр, gmail не изменён",
                        "done": "операция gmail выполнена",
                    }.get(resolution.mail_state, "почтовая операция не завершена")
                    if resolution.state == "undone":
                        mail = (
                            "локальный разбор отменён, gmail не изменён"
                            if resolution.mode == "review"
                            else "почтовая операция отменена"
                        )
                    choice = {
                        "KEEP": "оставить",
                        "ARCHIVE": "архив",
                        "TRASH": "удалить",
                        "ALWAYS_ARCHIVE": "всегда архивировать",
                        "ALWAYS_TRASH": "всегда удалять",
                    }.get(resolution.kind, resolution.kind.lower())
                    state_name = {
                        "closed": "разобрано",
                        "processing": "выполняется",
                        "undone": "отменено",
                        "undoing": "отмена не завершена",
                        "stale": "не завершено",
                    }.get(resolution.state, resolution.state)
                    subject = (
                        self.db.decrypt(message.content_cipher).get("subject", "без темы")[:100]
                        if message.content_cipher
                        else "письмо " + message.id
                    )
                    when = resolution.created.astimezone(ZoneInfo(settings["timezone"])).strftime(
                        "%d.%m %H:%M"
                    )
                    lines.append(
                        f"{when} · {subject}\n{message.sender[:100]}\n{choice} · {state_name}\n{mail}\n{resolution.result if resolution.state != 'undone' else ''}\nочистка telegram: {counts or 'нет подтверждённых сообщений'}"
                        + (
                            "\nчастичная/неподтверждённая доставка: требуется сверка чата"
                            if message.delivery in {"partial", "uncertain", "sending"}
                            else ""
                        )
                    )
                    if any(t.state.startswith("retained") for t in targets):
                        lines.append("старые сообщения telegram можно удалить вручную")
                    if resolution.state in {"closed", "undoing"}:
                        rows.append(
                            [
                                await self.button(
                                    s,
                                    "Отменить: " + subject[:55],
                                    "undo_triage",
                                    {"resolution_id": resolution.id},
                                )
                            ]
                        )
                if len(resolutions) > 4:
                    rows.append([await self.button(s, "дальше", "actions", {"offset": offset + 4})])
                if offset:
                    rows.append(
                        [await self.button(s, "предыдущие", "actions", {"offset": max(0, offset - 4)})]
                    )
                # Earlier/background actions retain their original conservative undo.
                if not offset:
                    older = (
                        await s.scalars(
                            select(Action)
                            .where(
                                ~Action.id.in_(
                                    select(Resolution.action_id).where(Resolution.action_id.is_not(None))
                                )
                            )
                            .order_by(Action.created.desc())
                            .limit(3)
                        )
                    ).all()
                    for action in older:
                        lines.append(
                            f"почтовая история: {action.message_id} · {action.kind.lower()} · {action.state}"
                        )
                        if action.state in {"done", "undoing"}:
                            rows.append(
                                [
                                    await self.button(
                                        s, "отменить " + action.kind.lower(), "undo", {"action_id": action.id}
                                    )
                                ]
                            )
                rows.append([await self.button(s, "повторить незавершённые задачи", "retry")])
                rows.append(await self.navigation(s))
                await self.emit(s, job.id, "\n\n".join(lines) or "действий пока нет", rows)
            elif command in {"unsubscribes", "trust"}:
                if command == "trust":
                    trust = await s.get(Trust, payload["trust_id"], with_for_update=True)
                    trust.enabled = payload["enabled"]
                    if trust.enabled and trust.message_id:
                        await enqueue(
                            s,
                            "trust-retry:" + job.id,
                            "unsubscribe",
                            "unsubscribe",
                            {"message_id": trust.message_id},
                        )
                offset = int(payload.get("offset", 0))
                trusts = list(
                    (await s.scalars(select(Trust).order_by(Trust.sender).offset(offset).limit(5))).all()
                )
                lines, rows = [], []
                for trust in trusts[:8]:
                    lines.append(
                        f"отправитель: {trust.sender}\nlist-id: {trust.list_id or 'нет'}\nдомен: {trust.domain}\n"
                        f"доверие: {trust.enabled}; {trust.status}"
                    )
                    rows.append(
                        [
                            await self.button(
                                s,
                                "отключить" if trust.enabled else "разрешить стандартную отписку",
                                "trust",
                                {"trust_id": trust.id, "enabled": not trust.enabled},
                            )
                        ]
                    )
                if len(trusts) > 8:
                    rows.append([await self.button(s, "дальше", "unsubscribes", {"offset": offset + 4})])
                rows.append(await self.navigation(s))
                await self.emit(
                    s, job.id, "\n\n".join(lines) or "рассылок с доступным one-click пока нет", rows
                )
            else:
                await self.emit(s, job.id, "команда недоступна; /start")
        return True
