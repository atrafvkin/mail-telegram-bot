"""One logical monthly report, separate preview/final deliveries and exact reconciliation."""

import copy
import hashlib
import json
from collections import defaultdict
from datetime import date, datetime
from decimal import Decimal

from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert

from .db import (
    Callback,
    Event,
    FinanceEvent,
    FinanceReport,
    FinanceScan,
    FinanceSource,
    Run,
    enqueue,
    now,
    uid,
)
from .finance_extraction import START, ZONE, normalized
from .telegram import authorized

MONTHS = (
    "январь",
    "февраль",
    "март",
    "апрель",
    "май",
    "июнь",
    "июль",
    "август",
    "сентябрь",
    "октябрь",
    "ноябрь",
    "декабрь",
)


def following(month):
    year, number = map(int, month.split("-"))
    return date(year + (number == 12), number % 12 + 1, 1)


def due(month):
    value = following(month)
    return datetime(value.year, value.month, 1, 10, tzinfo=ZONE)


def amount(value):
    return format(Decimal(value).normalize(), "f")


class MonthlyReports:
    def __init__(self, service):
        self.service, self.db, self.config = service, service.db, service.config

    async def snapshot(self, month, current=None):
        start, end = date.fromisoformat(month + "-01"), following(month)
        async with self.db.sessions() as s:
            events = list(
                await s.scalars(
                    select(FinanceEvent)
                    .where(FinanceEvent.state.in_(["confirmed", "review"]))
                    .order_by(FinanceEvent.occurred_on, FinanceEvent.id)
                )
            )
            sources = {row.id: row for row in await s.scalars(select(FinanceSource))}
            scans = list(await s.scalars(select(FinanceScan)))
        selected = [e for e in events if e.occurred_on and start <= e.occurred_on < end]
        confirmed = [e for e in selected if e.state == "confirmed"]
        review = [
            e
            for e in events
            if e.state == "review"
            and (
                e in selected
                or not e.occurred_on
                and sources[e.source_id].received_ms
                and datetime.fromtimestamp(sources[e.source_id].received_ms / 1000, ZONE).strftime("%Y-%m")
                == month
            )
        ]
        pending = sum(
            s.state in {"fetch", "pending", "working", "extracted", "failed"} for s in sources.values()
        )
        unavailable = sum(s.state == "unavailable" for s in sources.values())
        totals = defaultdict(lambda: {"charged": Decimal(0), "refunded": Decimal(0)})
        details = []
        for event in confirmed:
            totals[event.currency]["refunded" if event.kind == "refund" else "charged"] += event.amount
            details.append(
                {
                    "id": event.id,
                    "service": event.service,
                    "date": event.occurred_on.isoformat(),
                    "amount": amount(event.amount),
                    "currency": event.currency,
                    "kind": event.kind,
                }
            )
        return {
            "month": month,
            "charges": sum(e.kind == "charge" for e in confirmed),
            "refunds": sum(e.kind == "refund" for e in confirmed),
            "services": len({normalized(e.service) for e in confirmed}),
            "details": details,
            "totals": {
                currency: {
                    **{k: amount(v) for k, v in values.items()},
                    "net": amount(values["charged"] - values["refunded"]),
                }
                for currency, values in sorted(totals.items())
            },
            "review": len(review),
            "pending": pending,
            "unavailable": unavailable,
            "scan_complete": bool(scans)
            and all(s.state in {"complete", "complete_with_gaps"} for s in scans),
            "preliminary": (current or now()).astimezone(ZONE) < due(month),
        }

    def render(self, snapshot, role="preview", detailed=False, page=0):
        year, number = map(int, snapshot["month"].split("-"))
        lines = [f"подписки · {MONTHS[number - 1]} {year}"]
        if role == "preview" or snapshot["preliminary"]:
            lines.append("предварительный итог по доступным письмам")
        incomplete = snapshot["pending"] or snapshot["unavailable"] or not snapshot["scan_complete"]
        if incomplete:
            lines.append("сводка неполная: анализ доступных источников не завершён")
        lines.append(f"подтверждённых списаний: {snapshot['charges']} · сервисов: {snapshot['services']}")
        if not snapshot["details"]:
            lines.append("подтверждённых оплат подписок в доступных письмах пока не найдено")
        heading = list(lines)
        groups = defaultdict(list)
        for item in snapshot["details"]:
            groups[item["service"]].append(item)
        chosen = (
            list(sorted(groups.items()))[page * 5 : page * 5 + 5]
            if detailed
            else list(sorted(groups.items()))[:4]
        )
        for service, entries in chosen:
            lines.append("\n" + service[:120])
            for entry in entries[: 12 if detailed else 3]:
                lines.append(
                    f"{entry['date']}: {'возврат ' if entry['kind'] == 'refund' else ''}{entry['amount']} {entry['currency'].lower()}"
                )
            subtotals = defaultdict(lambda: Decimal(0))
            for entry in entries:
                subtotals[entry["currency"]] += Decimal(entry["amount"]) * (
                    -1 if entry["kind"] == "refund" else 1
                )
            lines.append(
                "итог сервиса: " + "; ".join(f"{amount(v)} {k.lower()}" for k, v in sorted(subtotals.items()))
            )
            if len(entries) > (12 if detailed else 3):
                lines.append(f"всего операций сервиса: {len(entries)}; все записи доступны в списке операций")
        totals_start = len(lines)
        lines.append("")
        for currency, values in snapshot["totals"].items():
            lines.append(
                f"{currency.lower()}: списано {values['charged']}, возвращено {values['refunded']}, итог {values['net']}"
            )
        if snapshot["review"]:
            lines.append(f"требует проверки: {snapshot['review']}")
        if snapshot["pending"]:
            lines.append(f"не обработано уведомлений за период учёта: {snapshot['pending']}")
        if snapshot["unavailable"]:
            lines.append(f"недоступно источников: {snapshot['unavailable']}")
        if role == "preview":
            lines.append(
                f"полная месячная сводка: {due(snapshot['month']):%d.%m.%Y}, 10:00 мск, после проверки почты"
            )
        body = "\n".join(lines)
        if len(body) > 3900:
            body = "\n".join(heading + ["подробности доступны в списке операций"] + lines[totals_start:])
        return body

    async def tick(self, current=None):
        if not self.service.finance.enabled or (await self.db.settings())["paused"]:
            return
        current = current or now()
        async with self.db.sessions.begin() as s:
            scans = list(await s.scalars(select(FinanceScan).where(FinanceScan.state == "listed")))
            for scan in scans:
                sources = list(await s.scalars(select(FinanceSource).where(FinanceSource.scan_id == scan.id)))
                if not any(x.state in {"fetch", "pending", "working", "extracted"} for x in sources):
                    scan.state = (
                        "complete_with_gaps"
                        if any(x.state in {"failed", "unavailable"} for x in sources)
                        else "complete"
                    )
                    await self.service.finance.dirty(s)
            month = START.strftime("%Y-%m")
            while due(month) <= current:
                # A completed ordinary check after the deadline, including catch-up after pause.
                checked = await s.scalar(
                    select(Run.id)
                    .where(Run.created >= due(month), Run.state.in_(["complete", "errors"]))
                    .limit(1)
                )
                if checked:
                    await s.execute(insert(FinanceReport).values(month=month).on_conflict_do_nothing())
                    report = await s.get(FinanceReport, month, with_for_update=True)
                    if "final" not in report.deliveries:
                        report.deliveries = {**report.deliveries, "final": {"state": "prepared"}}
                        report.dirty = True
                month = following(month).strftime("%Y-%m")
            months = list(await s.scalars(select(FinanceReport.month).where(FinanceReport.dirty.is_(True))))
        for month in months:
            await self.refresh(month, current)

    async def request_preview(self, month):
        if (await self.db.settings())["paused"]:
            return False
        if date.fromisoformat(month + "-01") < START or month > now().astimezone(ZONE).strftime("%Y-%m"):
            raise ValueError("месяц вне периода учёта")
        async with self.db.sessions.begin() as s:
            await s.execute(insert(FinanceReport).values(month=month).on_conflict_do_nothing())
            report = await s.get(FinanceReport, month, with_for_update=True)
            report.deliveries = {"preview": {"state": "prepared"}, **report.deliveries}
            report.dirty = True
        await self.refresh(month)
        return True

    async def refresh(self, month, current=None):
        async with self.db.sessions() as s:
            before_revision = (await s.get(FinanceReport, month)).revision
        snapshot = await self.snapshot(month, current)
        digest = hashlib.sha256(json.dumps(snapshot, ensure_ascii=False, sort_keys=True).encode()).hexdigest()
        async with self.db.sessions.begin() as s:
            report = await s.get(FinanceReport, month, with_for_update=True)
            changed_during_read = report.revision != before_revision
            if digest != report.digest:
                history = self.db.decrypt(report.history_cipher) if report.history_cipher else []
                report.revision += 1
                report.digest, report.content_cipher = digest, self.db.encrypt(snapshot)
                report.history_cipher = self.db.encrypt(
                    [*history, {"at": now().isoformat(), "revision": report.revision, "snapshot": snapshot}]
                )
            report.dirty = changed_during_read
            for role, delivery in report.deliveries.items():
                if delivery.get("state") not in {"uncertain", "sending", "blocked"}:
                    await enqueue(
                        s,
                        f"finance-report:{month}:{role}:{report.revision}",
                        "finance_notice",
                        "finance_report",
                        {"month": month, "role": role},
                        automatic=False,
                    )

    async def send(self, job):
        if (await self.db.settings())["paused"]:
            return False
        month, role = job.payload["month"], job.payload["role"]
        async with self.db.engine.begin() as conn:
            await conn.execute(
                text("select pg_advisory_xact_lock(hashtextextended(:key,0))"),
                {"key": "finance-report:" + month},
            )
            async with self.db.sessions.begin() as s:
                report = await s.get(FinanceReport, month, with_for_update=True)
                deliveries = copy.deepcopy(report.deliveries)
                slot = deliveries[role]
                if slot["state"] in {"sending", "uncertain", "blocked"}:
                    if slot["state"] == "sending":
                        slot["state"] = "uncertain"
                        report.deliveries = deliveries
                    return True
                snapshot = self.db.decrypt(report.content_cipher)
                body = self.render(snapshot, role)
                digest = hashlib.sha256(body.encode()).hexdigest()
                if slot.get("state") == "sent" and slot.get("digest") == digest:
                    return True
                cb = Callback(id=uid(), command="fin_month", payload={"month": month})
                s.add(cb)
                rows = [[("подробности", cb.id)]]
                target = slot.get("message_id")
                slot.update(
                    {
                        "state": "editing" if target else "sending",
                        "body_cipher": self.db.encrypt({"body": body}),
                        "target_digest": digest,
                    }
                )
                report.deliveries = deliveries
            try:
                sent = (
                    await self.service.telegram.edit(target, body, rows)
                    if target
                    else await self.service.telegram.text(body, rows=rows)
                )
            except (TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter) as exc:
                async with self.db.sessions.begin() as s:
                    report = await s.get(FinanceReport, month)
                    values = copy.deepcopy(report.deliveries)
                    if target and "message to edit not found" in str(exc).lower():
                        values[role].pop("message_id", None)
                        values[role]["state"] = "prepared"
                    else:
                        values[role]["state"] = (
                            "blocked" if isinstance(exc, TelegramForbiddenError) else "prepared"
                        )
                    report.deliveries = values
                if isinstance(exc, TelegramForbiddenError):
                    return True
                raise
            except Exception:
                if target:
                    raise  # editing the same known id is safe to retry
                async with self.db.sessions.begin() as s:
                    report = await s.get(FinanceReport, month)
                    values = copy.deepcopy(report.deliveries)
                    values[role]["state"] = "uncertain"
                    report.deliveries = values
                return True
            async with self.db.sessions.begin() as s:
                report = await s.get(FinanceReport, month)
                values = copy.deepcopy(report.deliveries)
                values[role].update(
                    {
                        "state": "sent",
                        "message_id": target or int(sent),
                        "digest": digest,
                        "confirmed_at": now().isoformat(),
                    }
                )
                report.deliveries = values
            return True

    async def observe(self, job):
        async with self.db.sessions() as s:
            event = await s.get(Event, job.payload["event_id"])
            data = self.db.decrypt(event.cipher)
        if not authorized(data, self.config.owner_user_id, self.config.owner_chat_id):
            return True
        message, bot_id = data.get("message", {}), data.get("_bot_id")
        parts = message.get("text", "").split()
        reply = message.get("report_reply", {})
        if (
            len(parts) != 3
            or parts[2] not in {"preview", "final"}
            or reply.get("from", {}).get("id") != bot_id
            or reply.get("chat", {}).get("id") != self.config.owner_chat_id
        ):
            return True
        month, role = parts[1:]
        async with self.db.sessions.begin() as s:
            report = await s.get(FinanceReport, month, with_for_update=True)
            if not report:
                return True
            values = copy.deepcopy(report.deliveries)
            slot = values.get(role, {})
            if (
                slot.get("state") not in {"sending", "uncertain"}
                or not slot.get("body_cipher")
                or reply.get("text") != self.db.decrypt(slot["body_cipher"])["body"]
            ):
                return True
            slot.update(
                {
                    "state": "sent",
                    "message_id": reply["message_id"],
                    "digest": slot["target_digest"],
                    "confirmed_at": now().isoformat(),
                    "proof_event": event.id,
                }
            )
            report.deliveries, report.dirty = values, True
            report.revision += 1
        await self.refresh(month)
        return True
