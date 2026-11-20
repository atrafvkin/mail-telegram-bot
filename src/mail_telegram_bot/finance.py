"""Durable financial queue, independent of mail actions, presentation and sync cursor."""

import hashlib
import json
from datetime import datetime, timedelta

from openai import AsyncOpenAI
from sqlalchemy import select, text, update
from sqlalchemy.dialects.postgresql import insert

from .db import (
    Account,
    FinanceEvent,
    FinanceReport,
    FinanceScan,
    FinanceSource,
    Job,
    Presentation,
    enqueue,
    now,
    uid,
)
from .finance_extraction import SYSTEM, ZONE, FinanceExtraction, FinanceFact, normalized, validate_fact
from .finance_text import candidate, current_text
from .inbox_archive import InboxArchiver
from .provider import ProviderError

START_MS = int(datetime(2026, 11, 1, tzinfo=ZONE).timestamp() * 1000)


def source_data(mail):
    return {
        "subject": mail.subject,
        "sender": mail.sender,
        "body": mail.finance_text
        if mail.finance_text is not None
        else current_text(mail.text)
        if not mail.nested_mail
        else "",
        "attachments_present": bool(mail.attachments),
        "received_ms": mail.received_ms,
        "unavailable_body": bool(mail.nested_mail and mail.finance_text is None),
        "labels": mail.labels,
    }


class Finances:
    def __init__(self, service, client=None):
        self.service, self.db, self.provider, self.config = (
            service,
            service.db,
            service.provider,
            service.config,
        )
        self.enabled = getattr(self.config, "subscriptions_enabled", False)
        self.client = client
        self.reader = InboxArchiver(self.db, self.provider)
        self.reader.read_interval = 1.0  # full get costs 60 units, reserve capacity for ordinary mail

    async def capture(self, s, mail):
        if self.enabled and mail.received_source == "internalDate" and mail.received_ms >= START_MS:
            await self.save_source(s, mail.provider_id, source_data(mail), delay=45)

    async def save_source(self, s, provider_id, data, delay=0):
        await s.execute(
            insert(FinanceSource)
            .values(id=uid(), provider_id=provider_id)
            .on_conflict_do_nothing(index_elements=["account_id", "provider_id"])
        )
        row = await s.scalar(
            select(FinanceSource)
            .where(FinanceSource.account_id == 1, FinanceSource.provider_id == provider_id)
            .with_for_update()
        )
        if row.state != "fetch":
            return row.id
        row.received_ms = data["received_ms"]
        if data["received_ms"] < START_MS or "DRAFT" in data.get("labels", []):
            row.state = "outside"
            return row.id
        # Retain only necessary text and metadata, not attachment names, bytes, URLs fetched, or EML.
        value = {
            k: data[k]
            for k in ("subject", "sender", "body", "attachments_present", "received_ms", "unavailable_body")
        }
        encoded = json.dumps(value, ensure_ascii=False)
        row.content_cipher, row.source_hash = (
            self.db.encrypt(value),
            hashlib.sha256(encoded.encode()).hexdigest(),
        )
        row.candidate = candidate(value["subject"], value["body"])
        if value["unavailable_body"]:
            row.state, row.problem = "unavailable", "текст письма недоступен"
        else:
            row.state = "pending" if row.candidate else "ignored"
        if row.state == "pending":
            await enqueue(
                s,
                "finance-analyze:" + row.id,
                "finance",
                "finance_analyze",
                {"source_id": row.id},
                automatic=False,
            )
            await s.execute(
                update(Job)
                .where(Job.key == "finance-analyze:" + row.id)
                .values(available=now() + timedelta(seconds=delay))
            )
        await self.dirty(s)
        return row.id

    async def dirty(self, s):
        await s.execute(update(FinanceReport).values(dirty=True, revision=FinanceReport.revision + 1))

    async def retry_failed(self, s):
        sources = list(
            await s.scalars(select(FinanceSource).where(FinanceSource.state == "failed").with_for_update())
        )
        for source in sources:
            analyze = bool(source.content_cipher)
            source.state, source.attempts, source.problem = "pending" if analyze else "fetch", 0, None
            key = ("finance-analyze:" if analyze else "finance-fetch:") + source.id
            await enqueue(
                s,
                key,
                "finance" if analyze else "finance_fetch",
                "finance_analyze" if analyze else "finance_fetch",
                {"source_id": source.id},
                automatic=False,
            )
            await s.execute(
                update(Job)
                .where(Job.key == key)
                .values(
                    state="ready", attempts=0, error=None, available=now(), lease_token=None, lease_until=None
                )
            )
            if source.scan_id:
                scan = await s.get(FinanceScan, source.scan_id)
                if scan.state == "complete_with_gaps":
                    scan.state = "listed"
        await self.dirty(s)
        return len(sources)

    async def start_scan(self, expected):
        if not self.enabled:
            raise ValueError("учёт подписок выключен")
        profile = await self.provider.profile()
        async with self.db.sessions.begin() as s:
            account = await s.get(Account, 1, with_for_update=True)
            if account.email != expected or profile["emailAddress"] != expected:
                raise ValueError("аккаунт gmail не совпадает с разрешённым")
            previous = await s.scalar(select(FinanceScan).order_by(FinanceScan.created.desc()).limit(1))
            if previous:
                return previous.id  # explicit initial pass is resumed, never restarted silently
            scan = FinanceScan(id=uid(), lower_ms=START_MS, upper_ms=int(now().timestamp() * 1000))
            s.add(scan)
            await s.flush()
            await enqueue(
                s,
                "finance-scan:" + scan.id,
                "finance_scan",
                "finance_scan",
                {"scan_id": scan.id},
                automatic=False,
            )
            await self.dirty(s)
            return scan.id

    async def scan(self, job):
        if (await self.db.settings())["paused"]:
            return False
        async with self.db.sessions() as s:
            scan = await s.get(FinanceScan, job.payload["scan_id"])
            if scan.state != "listing":
                return True
        query = f"after:{scan.lower_ms // 1000 - 1} before:{scan.upper_ms // 1000 + 1}"
        try:
            page = await self.reader.read(self.provider.list_messages, query, scan.token)
        except ProviderError as exc:
            if exc.status != 400 or not scan.token:
                raise
            async with self.db.sessions.begin() as s:
                (await s.get(FinanceScan, scan.id)).token = None
            return False
        async with self.db.sessions.begin() as s:
            ids = sorted({item["id"] for item in page.get("messages", [])})
            if ids:
                await s.execute(
                    insert(FinanceSource)
                    .values([{"id": uid(), "provider_id": mid, "scan_id": scan.id} for mid in ids])
                    .on_conflict_do_nothing(index_elements=["account_id", "provider_id"])
                )
                sources = list(
                    await s.scalars(
                        select(FinanceSource)
                        .where(FinanceSource.account_id == 1, FinanceSource.provider_id.in_(ids))
                        .order_by(FinanceSource.provider_id)
                        .with_for_update()
                    )
                )
                jobs = []
                for source in sources:
                    source.scan_id = scan.id
                    if source.state == "fetch":
                        jobs.append(
                            {
                                "id": uid(),
                                "key": "finance-fetch:" + source.id,
                                "lane": "finance_fetch",
                                "kind": "finance_fetch",
                                "payload": {"source_id": source.id},
                                "automatic": False,
                            }
                        )
                if jobs:
                    await s.execute(insert(Job).values(jobs).on_conflict_do_nothing(index_elements=["key"]))
            row = await s.get(FinanceScan, scan.id, with_for_update=True)
            row.token = page.get("nextPageToken")
            if not row.token:
                row.state = "listed"
            await self.dirty(s)
        return not bool(page.get("nextPageToken"))

    async def fetch(self, job):
        if (await self.db.settings())["paused"]:
            return False
        async with self.db.sessions() as s:
            source = await s.get(FinanceSource, job.payload["source_id"])
            if source.state != "fetch":
                return True
            scan = await s.get(FinanceScan, source.scan_id) if source.scan_id else None
        try:
            data = await self.reader.read(self.provider.financial_message, source.provider_id)
        except ProviderError as exc:
            if exc.status != 404:
                raise
            async with self.db.sessions.begin() as s:
                row = await s.get(FinanceSource, source.id)
                row.state, row.problem = "unavailable", "письмо недоступно в gmail"
                await self.dirty(s)
            return True
        async with self.db.sessions.begin() as s:
            if not data["received_ms"] or scan and not scan.lower_ms <= data["received_ms"] <= scan.upper_ms:
                row = await s.get(FinanceSource, source.id)
                row.received_ms, row.state = (
                    data["received_ms"],
                    "outside" if data["received_ms"] else "unavailable",
                )
                await self.dirty(s)
            else:
                await self.save_source(s, source.provider_id, data)
        return True

    async def analyze(self, job):
        if (await self.db.settings())["paused"]:
            return False
        sid = job.payload["source_id"]
        async with self.db.engine.begin() as conn:
            if not await conn.scalar(
                text("select pg_try_advisory_xact_lock(hashtextextended(:key,0))"),
                {"key": "finance-source:" + sid},
            ):
                return False
            async with self.db.sessions.begin() as s:
                row = await s.get(FinanceSource, sid, with_for_update=True)
                if row.state in {"done", "ignored", "outside", "unavailable", "failed"}:
                    return True
                data = self.db.decrypt(row.content_cipher)
                cached = self.db.decrypt(row.result_cipher) if row.result_cipher else None
                if not cached:
                    presenting = await s.scalar(
                        select(Presentation.id)
                        .where(
                            Presentation.provider_id == row.provider_id,
                            Presentation.status == "working",
                            Presentation.created >= now() - timedelta(seconds=95),
                        )
                        .limit(1)
                    )
                    if presenting:
                        return False
                    if row.attempts >= 3:
                        row.state, row.problem = "failed", "анализ не завершён после трёх попыток"
                        await self.dirty(s)
                        return True
                    row.state, row.attempts = "working", row.attempts + 1
                    row.calls = [
                        *row.calls,
                        {"started": now().isoformat(), "status": "working", "shared": False},
                    ]
            if not cached:
                try:
                    result, call = await self.generate(data)
                except Exception as exc:
                    async with self.db.sessions.begin() as s:
                        row = await s.get(FinanceSource, sid)
                        row.state, row.problem = "pending", type(exc).__name__
                        row.calls = [
                            *row.calls[:-1],
                            {**row.calls[-1], "status": "unconfirmed", "error": type(exc).__name__},
                        ]
                        await self.dirty(s)
                    raise
                cached = result.model_dump()
                async with self.db.sessions.begin() as s:
                    row = await s.get(FinanceSource, sid)
                    row.result_cipher, row.state = self.db.encrypt(cached), "extracted"
                    row.calls = [*row.calls[:-1], {**row.calls[-1], **call}]
            await self.record(sid, FinanceExtraction.model_validate(cached), data)
        return True

    async def generate(self, data):
        payload = {k: data[k] for k in ("subject", "sender", "body", "attachments_present")}
        if len(json.dumps(payload, ensure_ascii=False).encode()) > 80000:
            return FinanceExtraction(
                events=[], needs_review=True, reason="текст превышает предел анализа; требуется проверка"
            ), {"status": "budget", "usage": {}}
        client, owned = self.client, self.client is None
        if owned:
            key = getattr(self.config, "openai_api_key", None)
            if not key or not getattr(self.config, "gpt_enabled", True):
                raise RuntimeError("финансовый анализ временно недоступен")
            client = AsyncOpenAI(api_key=key.get_secret_value(), max_retries=0, timeout=60)
        try:
            response = await client.responses.parse(
                model=self.config.openai_model,
                input=[
                    {"role": "system", "content": SYSTEM},
                    {"role": "user", "content": json.dumps(payload, ensure_ascii=False)},
                ],
                text_format=FinanceExtraction,
                store=False,
                reasoning={"effort": "none"},
                max_output_tokens=8000,
            )
            if (
                response.status != "completed"
                or response.output_parsed is None
                or any(
                    getattr(c, "type", "") == "refusal"
                    for item in response.output
                    for c in getattr(item, "content", [])
                )
            ):
                result = FinanceExtraction(
                    events=[],
                    needs_review=True,
                    reason="ответ модели неполный или отклонён; требуется проверка",
                )
            else:
                result = FinanceExtraction.model_validate(response.output_parsed)
            return result, {
                "status": "completed",
                "request_id": getattr(response, "_request_id", None),
                "usage": {
                    k: getattr(response.usage, k, 0)
                    for k in ("input_tokens", "output_tokens", "total_tokens")
                }
                if response.usage
                else {},
            }
        finally:
            if owned:
                await client.close()

    async def record(self, source_id, extracted, source):
        async with self.db.sessions.begin() as s:
            await s.execute(text("select pg_advisory_xact_lock(hashtextextended('finance-ledger',0))"))
            row = await s.get(FinanceSource, source_id, with_for_update=True)
            if row.state == "done":
                return
            facts = extracted.events
            if not facts and extracted.needs_review:
                fields = {key: None for key in FinanceFact.model_fields}
                fields.update(
                    kind="charge",
                    status="unknown",
                    regularity="unknown",
                    amount_basis="unknown",
                    reference_kind="unknown",
                    uncertainty=[extracted.reason or "недостаточно данных в тексте"],
                )
                facts = [FinanceFact.model_validate(fields)]
            for position, fact in enumerate(facts):
                existing = await s.scalar(
                    select(FinanceEvent).where(
                        FinanceEvent.source_id == source_id, FinanceEvent.position == position
                    )
                )
                if existing:
                    continue  # cached re-analysis never overwrites manual corrections
                values, data = validate_fact(fact, source)
                event = FinanceEvent(
                    id=uid(),
                    source_id=source_id,
                    position=position,
                    **values,
                    data_cipher=self.db.encrypt(data),
                )
                if event.identity_key:
                    same = await s.scalar(
                        select(FinanceEvent).where(FinanceEvent.identity_key == event.identity_key)
                    )
                    if same:
                        # A reliable shared reference links notifications, not equal amount/date alone.
                        event.identity_key = None
                        if (
                            same.kind == event.kind
                            and same.amount == event.amount
                            and same.currency == event.currency
                            and same.occurred_on == event.occurred_on
                        ):
                            event.state, event.duplicate_of = "duplicate", same.id
                        else:
                            event.state = "review"
                            data["reasons"].append(
                                "общий идентификатор, но разные суммы или валюты; нужна сверка"
                            )
                            if not same.manual:
                                same.state = "review"
                if event.state == "confirmed":
                    possible = list(
                        await s.scalars(
                            select(FinanceEvent).where(
                                FinanceEvent.state.in_(["confirmed", "review"]),
                                FinanceEvent.kind == event.kind,
                                FinanceEvent.occurred_on == event.occurred_on,
                                FinanceEvent.amount == event.amount,
                                FinanceEvent.currency == event.currency,
                            )
                        )
                    )
                    for other in possible:
                        if normalized(other.service) != normalized(event.service):
                            continue
                        other_data = self.db.decrypt(other.data_cipher)
                        if (
                            other.identity_key
                            and event.identity_key
                            and other_data.get("reference_kind") == data.get("reference_kind")
                            and normalized(other_data.get("reference_issuer"))
                            == normalized(data.get("reference_issuer"))
                            and other_data.get("reference") != data.get("reference")
                        ):
                            continue  # distinct ids in the same issuer's namespace prove two payments
                        event.state = "review"
                        data["reasons"].append(
                            "возможное повторное уведомление; совпадения суммы и даты недостаточно для объединения"
                        )
                        if not other.manual:
                            other.state = "review"
                            other_data["reasons"] = [
                                *other_data.get("reasons", []),
                                "возможное повторное уведомление; подтвердите отдельную оплату или дубль",
                            ]
                            other.data_cipher = self.db.encrypt(other_data)
                event.data_cipher = self.db.encrypt(data)
                s.add(event)
                await s.flush()
            row.state, row.problem = "done", None
            await self.dirty(s)

    async def coverage(self):
        async with self.db.sessions() as s:
            scan = await s.scalar(select(FinanceScan).order_by(FinanceScan.created.desc()).limit(1))
            sources = list(await s.scalars(select(FinanceSource)))
            states = {state: sum(x.state == state for x in sources) for state in {x.state for x in sources}}
            calls = [call for row in sources for call in row.calls]
            return {
                "scan_id": scan.id if scan else None,
                "scan_state": scan.state if scan else "not_started",
                "lower_ms": scan.lower_ms if scan else START_MS,
                "upper_ms": scan.upper_ms if scan else None,
                "historical_sources": sum(x.scan_id == scan.id for x in sources) if scan else 0,
                "sources": len(sources),
                "states": states,
                "candidate_sources": sum(x.candidate for x in sources),
                "api_calls": len(calls),
                "unmeasured_calls": sum(not x.get("usage") for x in calls),
                "usage": {
                    k: sum(x.get("usage", {}).get(k, 0) for x in calls)
                    for k in ("input_tokens", "output_tokens", "total_tokens")
                },
            }


async def command(config, args):
    from .db import Database
    from .gmail import Gmail
    from .rules import RuleEngine
    from .service import Service
    from .telegram import Telegram

    db = Database(config.database_url.get_secret_value(), config.token_encryption_key.get_secret_value())
    gmail = Gmail(db)
    telegram = Telegram(config.bot_token.get_secret_value(), config.owner_chat_id)
    service = Service(db, gmail, telegram, RuleEngine(config.rules_path), config)
    try:
        async with db.sessions() as s:
            if (await s.get(Account, 1)).email != args.account:
                raise ValueError("аккаунт не совпадает")
        month = args.month or now().astimezone(ZONE).strftime("%Y-%m")
        if args.action == "scan":
            value = {"scan_id": await service.finance.start_scan(args.account)}
        elif args.action == "preview":
            value = {"preview_requested": await service.monthly.request_preview(month), "month": month}
        else:
            value = {
                "coverage": await service.finance.coverage(),
                "month": await service.monthly.snapshot(month),
            }
        print(json.dumps(value, ensure_ascii=False))
    finally:
        await gmail.close()
        await telegram.close()
        await db.engine.dispose()
