"""Owner-requested financial review in the existing single menu message."""

import copy
from datetime import date

from sqlalchemy import select, text

from .db import FinanceEvent, FinanceReport, FinanceSource, Setting, enqueue, now, uid
from .finance_extraction import CURRENCIES, START, ZONE, money, parse_date
from .finance_reports import amount, following


class FinanceUI:
    def __init__(self, service):
        self.service, self.db = service, service.db

    async def command(self, job, ui):
        command, payload = job.payload["command"], job.payload
        month = payload.get("month", now().astimezone(ZONE).strftime("%Y-%m"))
        page = max(0, int(payload.get("page", 0)))
        async with self.db.sessions.begin() as s:
            setting = await s.get(Setting, 1, with_for_update=True)
            if setting.value["paused"] and command in {
                "fin_confirm",
                "fin_exclude",
                "fin_duplicate",
                "fin_edit",
                "fin_edit_save",
                "fin_retry",
            }:
                await ui.emit(
                    s,
                    job.id,
                    "учёт подписок на паузе; сначала возобновите обработку",
                    [await ui.navigation(s)],
                )
                return True
            text_value, rows = "", []
            if command in {"subscriptions", "fin_month"}:
                snapshot = await self.service.monthly.snapshot(month)
                text_value = self.service.monthly.render(
                    snapshot, "preview" if snapshot["preliminary"] else "final", detailed=True, page=page
                )
                rows = [
                    [
                        await ui.button(s, "все операции", "fin_events", {"month": month}),
                        await ui.button(s, "требует проверки", "fin_review", {"month": month}),
                    ],
                    [await ui.button(s, "история", "fin_history")],
                ]
                if page:
                    rows.append(
                        [
                            await ui.button(
                                s, "предыдущие сервисы", "fin_month", {"month": month, "page": page - 1}
                            )
                        ]
                    )
                if (page + 1) * 5 < snapshot["services"]:
                    rows.append(
                        [
                            await ui.button(
                                s, "следующие сервисы", "fin_month", {"month": month, "page": page + 1}
                            )
                        ]
                    )
            elif command == "fin_history":
                months = {
                    row.strftime("%Y-%m")
                    for row in await s.scalars(
                        select(FinanceEvent.occurred_on).where(FinanceEvent.occurred_on >= START)
                    )
                }
                months.update(await s.scalars(select(FinanceReport.month)))
                months.add(now().astimezone(ZONE).strftime("%Y-%m"))
                text_value = "история подписок · учёт с 1 ноября 2026"
                rows = [
                    [await ui.button(s, value, "fin_month", {"month": value})]
                    for value in sorted(months, reverse=True)
                ]
            elif command in {"fin_review", "fin_events", "fin_choose_duplicate"}:
                query = select(FinanceEvent).order_by(
                    FinanceEvent.occurred_on.desc().nullslast(), FinanceEvent.id
                )
                if command == "fin_review":
                    query = query.where(FinanceEvent.state == "review")
                    text_value = "требует проверки · спорные записи не включены в подтверждённые суммы"
                elif command == "fin_events":
                    query = query.where(
                        FinanceEvent.state == "confirmed",
                        FinanceEvent.occurred_on >= date.fromisoformat(month + "-01"),
                        FinanceEvent.occurred_on < following(month),
                    )
                    text_value = "подтверждённые операции · " + month
                else:
                    query = query.where(
                        FinanceEvent.id != payload["event_id"],
                        FinanceEvent.state.in_(["review", "confirmed"]),
                    )
                    text_value = "выберите исходную операцию; текущая запись станет её дублем"
                events = list(await s.scalars(query.offset(page * 6).limit(7)))
                if not events:
                    text_value += "\nзаписей нет"
                for event in events[:6]:
                    label = f"{event.service or 'сервис неизвестен'} · {amount(event.amount) if event.amount else '?'} {(event.currency or '?').lower()} · {event.occurred_on or '?'}"
                    rows.append(
                        [
                            await ui.button(
                                s,
                                label[:120],
                                "fin_duplicate" if command == "fin_choose_duplicate" else "fin_event",
                                {
                                    "event_id": payload["event_id"],
                                    "revision": payload["revision"],
                                    "target_id": event.id,
                                }
                                if command == "fin_choose_duplicate"
                                else {"event_id": event.id},
                            )
                        ]
                    )
                if page:
                    rows.append(
                        [await ui.button(s, "назад по списку", command, {**payload, "page": page - 1})]
                    )
                if len(events) > 6:
                    rows.append([await ui.button(s, "дальше", command, {**payload, "page": page + 1})])
                if command == "fin_review":
                    failed = list(
                        await s.scalars(select(FinanceSource).where(FinanceSource.state == "failed").limit(1))
                    )
                    if failed:
                        rows.append([await ui.button(s, "повторить незавершённый анализ", "fin_retry")])
            elif command == "fin_event":
                event = await s.get(FinanceEvent, payload["event_id"])
                if not event:
                    return True
                data = self.db.decrypt(event.data_cipher)
                source = await s.get(FinanceSource, event.source_id)
                original = self.db.decrypt(source.content_cipher)
                pieces = list(
                    dict.fromkeys(
                        data.get(key)
                        for key in (
                            "payment_evidence",
                            "recurring_evidence",
                            "amount_evidence",
                            "date_evidence",
                        )
                        if data.get(key)
                    )
                )
                excerpt = (
                    "\n".join(pieces)
                    or original["body"][:1200]
                    or "текст письма отсутствует; вложения не анализировались"
                )
                text_value = (
                    f"{event.service or 'сервис неизвестен'}\n"
                    f"{'возврат' if event.kind == 'refund' else 'списание'}: {amount(event.amount) if event.amount else '?'} {(event.currency or '?').lower()}\n"
                    f"дата операции: {event.occurred_on or 'не подтверждена'}\nпериод: {data.get('period') or 'не указан'}\n"
                    f"статус: { {'review': 'требует проверки', 'confirmed': 'подтверждено', 'excluded': 'исключено', 'duplicate': 'дубль', 'outside_period': 'до начала учёта'}.get(event.state, event.state) }\n"
                    + "\n".join(data.get("reasons", []))
                    + "\n\nфрагмент письма:\n"
                    + excerpt[:1800]
                )
                args = {"event_id": event.id, "revision": event.revision}
                rows = [
                    [
                        await ui.button(
                            s,
                            "подтвердить оплату подписки"
                            if event.kind == "charge"
                            else "подтвердить возврат подписки",
                            "fin_confirm",
                            args,
                        )
                    ],
                    [
                        await ui.button(s, "исключить", "fin_exclude", args),
                        await ui.button(s, "уточнить данные", "fin_edit", args),
                    ],
                    [await ui.button(s, "отметить дубль", "fin_choose_duplicate", args)],
                ]
            elif command == "fin_edit":
                setting.value = {
                    **setting.value,
                    "finance_edit": {"event_id": payload["event_id"], "revision": payload["revision"]},
                }
                text_value = "пришлите уточнения одним сообщением, по строке на поле:\nсервис: название\nсумма: 19.99\nвалюта: usd\nдата: 2026-11-15\nтип: списание или возврат\nпериод: ежемесячно\n\nэто пример формата. укажите свои данные; затем отдельно подтвердите операцию."
                rows = [[await ui.button(s, "отменить ввод", "fin_cancel")]]
            elif command == "fin_cancel":
                setting.value = {**setting.value, "finance_edit": None}
                text_value = "ввод отменён"
            elif command in {"fin_confirm", "fin_exclude", "fin_duplicate", "fin_edit_save"}:
                await s.execute(text("select pg_advisory_xact_lock(hashtextextended('finance-ledger',0))"))
                args = setting.value.get("finance_edit") if command == "fin_edit_save" else payload
                event = (
                    await s.get(FinanceEvent, (args or {}).get("event_id"), with_for_update=True)
                    if args
                    else None
                )
                if not event or event.revision != args["revision"]:
                    text_value = "запись уже изменена; откройте её заново"
                else:
                    data = self.db.decrypt(event.data_cipher)
                    before = {
                        "state": event.state,
                        "service": event.service,
                        "amount": str(event.amount) if event.amount is not None else None,
                        "currency": event.currency,
                        "date": str(event.occurred_on) if event.occurred_on else None,
                        "kind": event.kind,
                        "duplicate_of": event.duplicate_of,
                        "data": copy.deepcopy(data),
                    }
                    error = None
                    if command == "fin_edit_save":
                        try:
                            changes = dict(
                                line.split(":", 1)
                                for line in payload.get("argument", "").splitlines()
                                if line.strip()
                            )
                            changes = {k.strip().lower(): v.strip() for k, v in changes.items()}
                            if not changes or set(changes) - {
                                "сервис",
                                "сумма",
                                "валюта",
                                "дата",
                                "тип",
                                "период",
                            }:
                                raise ValueError()
                            if (
                                "сумма" in changes
                                and money(changes["сумма"].replace(",", ".")) is None
                                or "дата" in changes
                                and parse_date(changes["дата"]) is None
                                or "валюта" in changes
                                and changes["валюта"].upper() not in CURRENCIES
                                or "тип" in changes
                                and changes["тип"] not in {"списание", "возврат"}
                            ):
                                raise ValueError()
                            if "сервис" in changes:
                                event.service = changes["сервис"][:160]
                            if "сумма" in changes:
                                event.amount = money(changes["сумма"].replace(",", "."))
                            if "валюта" in changes:
                                event.currency = changes["валюта"].upper()
                            if "дата" in changes:
                                event.occurred_on = parse_date(changes["дата"])
                            if "тип" in changes:
                                event.kind = "refund" if changes["тип"] == "возврат" else "charge"
                            if "период" in changes:
                                data = {**data, "period": changes["период"][:160]}
                            event.state, event.identity_key, event.duplicate_of = "review", None, None
                            data["reasons"] = [
                                "данные уточнены владельцем; подтвердите состоявшуюся регулярную операцию"
                            ]
                            setting.value = {**setting.value, "finance_edit": None}
                        except ValueError:
                            error = "формат не распознан. сумма: положительное число; валюта: код; дата: год-месяц-день. повторите ввод."
                    elif command == "fin_confirm":
                        if (
                            not event.service
                            or not event.amount
                            or not event.currency
                            or not event.occurred_on
                            or event.occurred_on > now().astimezone(ZONE).date()
                        ):
                            error = "сначала уточните сервис, сумму, валюту и состоявшуюся дату операции"
                        else:
                            event.state, event.duplicate_of = (
                                "confirmed" if event.occurred_on >= START else "outside_period",
                                None,
                            )
                            data["reasons"] = []
                            data["owner_confirmed_recurring_payment"] = True
                    elif command == "fin_exclude":
                        event.state, event.identity_key, event.duplicate_of = "excluded", None, None
                        data["reasons"] = ["исключено владельцем"]
                    else:
                        target = await s.get(FinanceEvent, payload["target_id"])
                        if (
                            not target
                            or target.id == event.id
                            or target.state not in {"confirmed", "review"}
                            or target.duplicate_of
                        ):
                            error = "исходная операция изменилась; выберите её заново"
                        else:
                            event.state, event.identity_key, event.duplicate_of = "duplicate", None, target.id
                            data["reasons"] = ["владелец подтвердил дубль"]
                    if error:
                        text_value = error
                    else:
                        data["manual_values"] = {
                            "service": event.service,
                            "amount": str(event.amount) if event.amount is not None else None,
                            "currency": event.currency,
                            "date": str(event.occurred_on) if event.occurred_on else None,
                            "kind": event.kind,
                            "duplicate_of": event.duplicate_of,
                        }
                        history = self.db.decrypt(event.history_cipher) if event.history_cipher else []
                        event.history_cipher = self.db.encrypt(
                            [
                                *history,
                                {
                                    "at": now().isoformat(),
                                    "owner": self.service.config.owner_user_id,
                                    "command": command,
                                    "before": before,
                                },
                            ]
                        )
                        event.manual, event.revision, event.data_cipher = (
                            True,
                            event.revision + 1,
                            self.db.encrypt(data),
                        )
                        await self.service.finance.dirty(s)
                        text_value = "изменение сохранено; соответствующий месяц обновится автоматически"
                        rows = [[await ui.button(s, "открыть запись", "fin_event", {"event_id": event.id})]]
            elif command == "fin_retry":
                sources = list(
                    await s.scalars(
                        select(FinanceSource).where(FinanceSource.state == "failed").with_for_update()
                    )
                )
                for source in sources:
                    source.state, source.attempts = "pending" if source.content_cipher else "fetch", 0
                    await enqueue(
                        s,
                        "finance-retry:" + uid(),
                        "finance" if source.content_cipher else "finance_fetch",
                        "finance_analyze" if source.content_cipher else "finance_fetch",
                        {"source_id": source.id},
                        automatic=False,
                    )
                text_value = f"повтор анализа поставлен в очередь: {len(sources)}"
                await self.service.finance.dirty(s)
            else:
                return True
            rows.append(await ui.navigation(s, "subscriptions"))
            await ui.emit(s, job.id, text_value[:3950], rows)
        return True
