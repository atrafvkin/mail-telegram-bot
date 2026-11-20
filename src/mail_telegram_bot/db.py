import json
import secrets
from contextvars import ContextVar
from datetime import UTC, date, datetime
from decimal import Decimal

from cryptography.fernet import Fernet
from sqlalchemy import (
    BigInteger,
    Boolean,
    Date,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    select,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, insert
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from .config import database_url


def now():
    return datetime.now(UTC)


def uid():
    return secrets.token_urlsafe(12)


job_origin = ContextVar("job_origin", default=(False, None))


class Base(DeclarativeBase):
    """схема управляется только alembic."""


class Setting(Base):
    __tablename__ = "settings"
    id: Mapped[int] = mapped_column(primary_key=True, default=1)
    value: Mapped[dict] = mapped_column(JSONB, default=dict)


class Account(Base):
    __tablename__ = "accounts"
    id: Mapped[int] = mapped_column(primary_key=True, default=1)
    email: Mapped[str] = mapped_column(String, default="")
    token_cipher: Mapped[str] = mapped_column(Text, default="")
    start_ms: Mapped[int | None] = mapped_column(BigInteger)
    cursor: Mapped[str | None] = mapped_column(String)
    scan: Mapped[dict] = mapped_column(JSONB, default=dict)


class Run(Base):
    __tablename__ = "runs"
    id: Mapped[str] = mapped_column(String, primary_key=True, default=uid)
    created: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)
    state: Mapped[str] = mapped_column(String, default="syncing")
    automatic: Mapped[bool] = mapped_column(Boolean, default=False, server_default="false")
    notified: Mapped[bool] = mapped_column(Boolean, default=False)
    errors: Mapped[int] = mapped_column(Integer, default=0)


class CheckReport(Base):
    __tablename__ = "check_reports"
    __table_args__ = (
        UniqueConstraint("account_id", "chat_id", "run_id"),
        UniqueConstraint("chat_id", "telegram_id"),
        Index("report_current", "account_id", "chat_id", unique=True, postgresql_where=text("is_current")),
    )
    id: Mapped[str] = mapped_column(String, primary_key=True, default=uid)
    account_id: Mapped[int] = mapped_column(ForeignKey("accounts.id"), default=1)
    chat_id: Mapped[int] = mapped_column(BigInteger)
    run_id: Mapped[str | None] = mapped_column(ForeignKey("runs.id"))
    run_created: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    body: Mapped[str] = mapped_column(Text)
    state: Mapped[str] = mapped_column(String, default="prepared")
    telegram_id: Mapped[int | None] = mapped_column(BigInteger)
    sent_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    is_current: Mapped[bool] = mapped_column(Boolean, default=False)
    delete_state: Mapped[str] = mapped_column(String, default="none")
    delete_attempts: Mapped[int] = mapped_column(Integer, default=0)
    problem: Mapped[str | None] = mapped_column(Text)
    proof: Mapped[dict] = mapped_column(JSONB, default=dict)


class InboxArchive(Base):
    __tablename__ = "inbox_archives"
    id: Mapped[str] = mapped_column(String, primary_key=True, default=uid)
    account_id: Mapped[int] = mapped_column(ForeignKey("accounts.id"), default=1)
    boundary: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    start_history: Mapped[str] = mapped_column(String)
    state: Mapped[str] = mapped_column(String, default="scanning")
    scan: Mapped[dict] = mapped_column(JSONB, default=dict)
    frozen_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    manifest_hash: Mapped[str | None] = mapped_column(String)
    count: Mapped[int] = mapped_column(Integer, default=0)
    result: Mapped[dict] = mapped_column(JSONB, default=dict)


class InboxArchiveItem(Base):
    __tablename__ = "inbox_archive_items"
    __table_args__ = (UniqueConstraint("archive_id", "provider_id"),)
    id: Mapped[str] = mapped_column(String, primary_key=True, default=uid)
    archive_id: Mapped[str] = mapped_column(ForeignKey("inbox_archives.id"), index=True)
    provider_id: Mapped[str] = mapped_column(String)
    before: Mapped[dict] = mapped_column(JSONB, default=dict)
    after: Mapped[dict] = mapped_column(JSONB, default=dict)
    state: Mapped[str] = mapped_column(String, default="candidate")
    selected: Mapped[bool] = mapped_column(Boolean, default=False)
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    batch_id: Mapped[str | None] = mapped_column(String)
    acknowledged: Mapped[bool] = mapped_column(Boolean, default=False)
    problem: Mapped[str | None] = mapped_column(String)
    undo_state: Mapped[str] = mapped_column(String, default="none")
    undo_after: Mapped[dict] = mapped_column(JSONB, default=dict)


class Message(Base):
    __tablename__ = "messages"
    __table_args__ = (UniqueConstraint("account_id", "provider_id"),)
    id: Mapped[str] = mapped_column(String, primary_key=True, default=uid)
    account_id: Mapped[int] = mapped_column(ForeignKey("accounts.id"), default=1)
    provider_id: Mapped[str] = mapped_column(String)
    run_id: Mapped[str | None] = mapped_column(ForeignKey("runs.id"), index=True)
    sender: Mapped[str] = mapped_column(String, default="", index=True)
    received_ms: Mapped[int] = mapped_column(BigInteger, default=0)
    content_cipher: Mapped[str | None] = mapped_column(Text)
    labels: Mapped[list] = mapped_column(JSONB, default=list)
    original_labels: Mapped[list] = mapped_column(JSONB, default=list)
    history_id: Mapped[str] = mapped_column(String, default="")
    decision: Mapped[dict] = mapped_column(JSONB, default=dict)
    processing: Mapped[str] = mapped_column(String, default="pending")
    delivery: Mapped[str] = mapped_column(String, default="pending")
    unsubscribe: Mapped[str] = mapped_column(String, default="none")
    resolved: Mapped[bool] = mapped_column(Boolean, default=False)
    started: Mapped[bool] = mapped_column(Boolean, default=False)
    card_id: Mapped[int | None] = mapped_column(BigInteger)
    card_chat_id: Mapped[int | None] = mapped_column(BigInteger)
    card_type: Mapped[str] = mapped_column(String, default="legacy", server_default="legacy")
    card_version: Mapped[int] = mapped_column(Integer, default=1, server_default="1")
    triage_state: Mapped[str] = mapped_column(String, default="open", server_default="open")
    resolution_id: Mapped[str | None] = mapped_column(String)
    generation: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    operation_status: Mapped[str] = mapped_column(Text, default="", server_default="")
    pending_rule: Mapped[dict] = mapped_column(JSONB, default=dict, server_default="{}")
    revision: Mapped[int] = mapped_column(Integer, default=0)
    problem: Mapped[str | None] = mapped_column(Text)
    created: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)


class Part(Base):
    __tablename__ = "delivery_parts"
    __table_args__ = (UniqueConstraint("message_id", "part_key"),)
    id: Mapped[str] = mapped_column(String, primary_key=True, default=uid)
    message_id: Mapped[str] = mapped_column(ForeignKey("messages.id"), index=True)
    part_key: Mapped[str] = mapped_column(String)
    kind: Mapped[str] = mapped_column(String)
    content_cipher: Mapped[str] = mapped_column(Text)
    position: Mapped[int] = mapped_column(Integer)
    state: Mapped[str] = mapped_column(String, default="pending")
    telegram_id: Mapped[int | None] = mapped_column(BigInteger)
    problem: Mapped[str | None] = mapped_column(Text)
    generation: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    telegram_chat_id: Mapped[int | None] = mapped_column(BigInteger)
    telegram_date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    warning_sent: Mapped[bool] = mapped_column(Boolean, default=False)


class Presentation(Base):
    __tablename__ = "presentations"
    __table_args__ = (UniqueConstraint("account_id", "provider_id", "source_hash"),)
    id: Mapped[str] = mapped_column(String, primary_key=True, default=uid)
    message_id: Mapped[str] = mapped_column(ForeignKey("messages.id"), index=True)
    account_id: Mapped[int] = mapped_column(ForeignKey("accounts.id"))
    provider_id: Mapped[str] = mapped_column(String)
    source_hash: Mapped[str] = mapped_column(String)
    model: Mapped[str] = mapped_column(String)
    prompt_version: Mapped[str] = mapped_column(String)
    status: Mapped[str] = mapped_column(String)
    content_cipher: Mapped[str] = mapped_column(Text)
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    request_id: Mapped[str | None] = mapped_column(String)
    latency_ms: Mapped[int] = mapped_column(Integer, default=0)
    usage: Mapped[dict] = mapped_column(JSONB, default=dict)
    created: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)


class DecisionRecord(Base):
    __tablename__ = "decision_history"
    id: Mapped[str] = mapped_column(String, primary_key=True, default=uid)
    message_id: Mapped[str] = mapped_column(ForeignKey("messages.id"), index=True)
    decision: Mapped[dict] = mapped_column(JSONB)
    created: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)


class SenderRule(Base):
    __tablename__ = "sender_rules"
    __table_args__ = (UniqueConstraint("account_id", "sender"),)
    id: Mapped[str] = mapped_column(String, primary_key=True, default=uid)
    account_id: Mapped[int] = mapped_column(ForeignKey("accounts.id"), default=1)
    sender: Mapped[str] = mapped_column(String)
    action: Mapped[str] = mapped_column(String)
    enabled: Mapped[bool] = mapped_column(Boolean, default=True)
    unsubscribe: Mapped[bool] = mapped_column(Boolean, default=False)
    version: Mapped[int] = mapped_column(Integer, default=1)
    created: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)

    def as_rule(self):
        return {k: getattr(self, k) for k in ("sender", "action", "enabled", "unsubscribe", "version")}


class Trust(Base):
    __tablename__ = "unsubscribe_trust"
    __table_args__ = (UniqueConstraint("account_id", "sender", "list_id", "domain"),)
    id: Mapped[str] = mapped_column(String, primary_key=True, default=uid)
    account_id: Mapped[int] = mapped_column(ForeignKey("accounts.id"), default=1)
    sender: Mapped[str] = mapped_column(String)
    list_id: Mapped[str] = mapped_column(String, default="")
    domain: Mapped[str] = mapped_column(String)
    enabled: Mapped[bool] = mapped_column(Boolean, default=False)
    last_sent: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    status: Mapped[str] = mapped_column(String, default="нужна настройка доверия к рассылке")
    message_id: Mapped[str | None] = mapped_column(ForeignKey("messages.id"))


class Job(Base):
    __tablename__ = "jobs"
    id: Mapped[str] = mapped_column(String, primary_key=True, default=uid)
    key: Mapped[str] = mapped_column(String, unique=True)
    lane: Mapped[str] = mapped_column(String, index=True)
    kind: Mapped[str] = mapped_column(String)
    payload: Mapped[dict] = mapped_column(JSONB, default=dict)
    run_id: Mapped[str | None] = mapped_column(ForeignKey("runs.id"), index=True)
    state: Mapped[str] = mapped_column(String, default="ready", index=True)
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    available: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)
    automatic: Mapped[bool] = mapped_column(Boolean, default=False, server_default="false", index=True)
    lease_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    lease_token: Mapped[str | None] = mapped_column(String)
    error: Mapped[str | None] = mapped_column(Text)


class Action(Base):
    __tablename__ = "actions"
    id: Mapped[str] = mapped_column(String, primary_key=True, default=uid)
    key: Mapped[str] = mapped_column(String, unique=True)
    message_id: Mapped[str] = mapped_column(ForeignKey("messages.id"), index=True)
    kind: Mapped[str] = mapped_column(String)
    state: Mapped[str] = mapped_column(String, default="prepared")
    automatic: Mapped[bool] = mapped_column(Boolean, default=False)
    before: Mapped[dict] = mapped_column(JSONB, default=dict)
    after: Mapped[dict] = mapped_column(JSONB, default=dict)
    delta: Mapped[dict] = mapped_column(JSONB, default=dict)
    problem: Mapped[str | None] = mapped_column(Text)
    created: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)


class Resolution(Base):
    __tablename__ = "resolutions"
    id: Mapped[str] = mapped_column(String, primary_key=True, default=uid)
    key: Mapped[str] = mapped_column(String, unique=True)
    message_id: Mapped[str] = mapped_column(ForeignKey("messages.id"), index=True)
    generation: Mapped[int] = mapped_column(Integer)
    kind: Mapped[str] = mapped_column(String)
    mode: Mapped[str] = mapped_column(String)
    state: Mapped[str] = mapped_column(String, default="processing")
    action_id: Mapped[str | None] = mapped_column(ForeignKey("actions.id"))
    mail_state: Mapped[str] = mapped_column(String, default="pending")
    rule_before: Mapped[dict] = mapped_column(JSONB, default=dict)
    rule_after: Mapped[dict] = mapped_column(JSONB, default=dict)
    result: Mapped[str] = mapped_column(Text, default="")
    created: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)
    closed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class CleanupTarget(Base):
    __tablename__ = "cleanup_targets"
    __table_args__ = (UniqueConstraint("chat_id", "telegram_id"),)
    id: Mapped[str] = mapped_column(String, primary_key=True, default=uid)
    resolution_id: Mapped[str] = mapped_column(ForeignKey("resolutions.id"), index=True)
    message_id: Mapped[str] = mapped_column(ForeignKey("messages.id"))
    generation: Mapped[int] = mapped_column(Integer)
    chat_id: Mapped[int] = mapped_column(BigInteger)
    telegram_id: Mapped[int] = mapped_column(BigInteger)
    telegram_date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    kind: Mapped[str] = mapped_column(String)
    position: Mapped[int] = mapped_column(Integer, default=0)
    state: Mapped[str] = mapped_column(String, default="pending")
    problem: Mapped[str | None] = mapped_column(Text)


class Callback(Base):
    __tablename__ = "callbacks"
    id: Mapped[str] = mapped_column(String, primary_key=True, default=uid)
    command: Mapped[str] = mapped_column(String)
    payload: Mapped[dict] = mapped_column(JSONB, default=dict)
    message_id: Mapped[str | None] = mapped_column(ForeignKey("messages.id"))
    revision: Mapped[int | None] = mapped_column(Integer)
    used: Mapped[bool] = mapped_column(Boolean, default=False)
    created: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)


class Event(Base):
    __tablename__ = "telegram_events"
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    cipher: Mapped[str] = mapped_column(Text)
    created: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)


class Bulk(Base):
    __tablename__ = "bulk_operations"
    id: Mapped[str] = mapped_column(String, primary_key=True, default=uid)
    sender: Mapped[str] = mapped_column(String)
    action: Mapped[str] = mapped_column(String)
    state: Mapped[str] = mapped_column(String, default="scanning")
    before_ms: Mapped[int] = mapped_column(BigInteger)
    page_token: Mapped[str | None] = mapped_column(String)
    count: Mapped[int] = mapped_column(Integer, default=0)


class BulkItem(Base):
    __tablename__ = "bulk_items"
    __table_args__ = (UniqueConstraint("bulk_id", "provider_id"),)
    id: Mapped[str] = mapped_column(String, primary_key=True, default=uid)
    bulk_id: Mapped[str] = mapped_column(ForeignKey("bulk_operations.id"))
    provider_id: Mapped[str] = mapped_column(String)
    state: Mapped[str] = mapped_column(String, default="pending")
    problem: Mapped[str | None] = mapped_column(Text)


class FinanceScan(Base):
    __tablename__ = "finance_scans"
    id: Mapped[str] = mapped_column(String, primary_key=True, default=uid)
    lower_ms: Mapped[int] = mapped_column(BigInteger)
    upper_ms: Mapped[int] = mapped_column(BigInteger)
    state: Mapped[str] = mapped_column(String, default="listing")
    token: Mapped[str | None] = mapped_column(String)
    created: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)


class FinanceSource(Base):
    __tablename__ = "finance_sources"
    __table_args__ = (UniqueConstraint("account_id", "provider_id"),)
    id: Mapped[str] = mapped_column(String, primary_key=True, default=uid)
    account_id: Mapped[int] = mapped_column(ForeignKey("accounts.id"), default=1)
    provider_id: Mapped[str] = mapped_column(String)
    scan_id: Mapped[str | None] = mapped_column(ForeignKey("finance_scans.id"))
    received_ms: Mapped[int | None] = mapped_column(BigInteger)
    content_cipher: Mapped[str] = mapped_column(Text, default="")
    source_hash: Mapped[str] = mapped_column(String, default="")
    state: Mapped[str] = mapped_column(String, default="fetch")
    candidate: Mapped[bool] = mapped_column(Boolean, default=False)
    result_cipher: Mapped[str] = mapped_column(Text, default="")
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    calls: Mapped[list] = mapped_column(JSONB, default=list)
    problem: Mapped[str | None] = mapped_column(String)
    created: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=now)


class FinanceEvent(Base):
    __tablename__ = "finance_events"
    __table_args__ = (UniqueConstraint("source_id", "position"),)
    id: Mapped[str] = mapped_column(String, primary_key=True, default=uid)
    source_id: Mapped[str] = mapped_column(ForeignKey("finance_sources.id"), index=True)
    position: Mapped[int] = mapped_column(Integer)
    state: Mapped[str] = mapped_column(String, default="review")
    service: Mapped[str] = mapped_column(String, default="")
    kind: Mapped[str] = mapped_column(String, default="charge")
    amount: Mapped[Decimal | None] = mapped_column(Numeric(30, 8))
    currency: Mapped[str | None] = mapped_column(String)
    occurred_on: Mapped[date | None] = mapped_column(Date)
    identity_key: Mapped[str | None] = mapped_column(String, unique=True)
    duplicate_of: Mapped[str | None] = mapped_column(ForeignKey("finance_events.id"))
    data_cipher: Mapped[str] = mapped_column(Text)
    history_cipher: Mapped[str] = mapped_column(Text, default="")
    manual: Mapped[bool] = mapped_column(Boolean, default=False)
    revision: Mapped[int] = mapped_column(Integer, default=0)


class FinanceReport(Base):
    __tablename__ = "finance_reports"
    month: Mapped[str] = mapped_column(String, primary_key=True)
    content_cipher: Mapped[str] = mapped_column(Text, default="")
    history_cipher: Mapped[str] = mapped_column(Text, default="")
    digest: Mapped[str] = mapped_column(String, default="")
    revision: Mapped[int] = mapped_column(Integer, default=0)
    deliveries: Mapped[dict] = mapped_column(JSONB, default=dict)
    dirty: Mapped[bool] = mapped_column(Boolean, default=True)


Index("jobs_claim", Job.lane, Job.state, Job.available)


class Database:
    def __init__(self, url: str, key: str):
        self.engine = create_async_engine(database_url(url), pool_pre_ping=True, pool_size=12, max_overflow=8)
        self.sessions = async_sessionmaker(self.engine, expire_on_commit=False)
        self.crypto = Fernet(key.encode())

    def encrypt(self, data) -> str:
        return self.crypto.encrypt(json.dumps(data, ensure_ascii=False).encode()).decode()

    def decrypt(self, cipher):
        return json.loads(self.crypto.decrypt(cipher.encode()))

    async def bootstrap(self, config):
        async with self.sessions.begin() as s:
            await s.execute(
                insert(Setting)
                .values(
                    id=1,
                    value={
                        "timezone": config.initial_timezone,
                        "schedule": config.initial_schedule,
                        "paused": False,
                        "mode": "review",
                        "poll_offset": 0,
                        "scheduler_checked": now().isoformat(),
                        "last_success": None,
                        "access": "not_connected",
                    },
                )
                .on_conflict_do_nothing()
            )
            await s.execute(insert(Account).values(id=1).on_conflict_do_nothing())

    async def settings(self):
        async with self.sessions() as s:
            return dict((await s.get(Setting, 1)).value)


async def enqueue(s, key, lane, kind, payload=None, run_id=None, *, automatic=None):
    inherited, inherited_run = job_origin.get()
    automatic = inherited if automatic is None else automatic
    run_id = run_id or (inherited_run if automatic else None)
    if automatic and run_id:
        run = await s.get(Run, run_id)
        if run is not None and not run.automatic:
            automatic = False
    if kind in {"parts", "deliver"} and payload and "generation" not in payload:
        message = await s.get(Message, payload["message_id"])
        if message:
            payload = {**payload, "generation": message.generation}
    # Slow model calls have their own workers; uploads and UI remain independent.
    if kind == "deliver":
        lane = "presentation"
    await s.execute(
        insert(Job)
        .values(
            id=uid(), key=key, lane=lane, kind=kind, payload=payload or {}, run_id=run_id, automatic=automatic
        )
        .on_conflict_do_nothing(index_elements=["key"])
    )


async def lock_message(s, message_id: str):
    identity = (
        await s.execute(select(Message.account_id, Message.provider_id).where(Message.id == message_id))
    ).first()
    if identity:
        await lock_provider(s, identity.account_id, identity.provider_id)
    await s.execute(
        text("select pg_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": "message:" + message_id}
    )


async def lock_provider(connection, account_id, provider_id):
    await connection.execute(
        text("select pg_advisory_xact_lock(hashtextextended(:key, 0))"),
        {"key": f"gmail-message:{account_id}:{provider_id}"},
    )


async def lock_providers(connection, account_id, provider_ids):
    keys = sorted({f"gmail-message:{account_id}:{mid}" for mid in provider_ids})
    await connection.execute(
        text(
            "select pg_advisory_xact_lock(hashtextextended(key,0)) from "
            "(select unnest(cast(:keys as text[])) as key order by key) ordered_keys"
        ),
        {"keys": keys},
    )


def record_decision(s, message, decision):
    value = decision.to_dict()
    if value != message.decision:
        s.add(DecisionRecord(message_id=message.id, decision=value))
        message.decision = value


async def lock_sender(s, sender):
    await s.execute(
        text("select pg_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": "sender:" + sender}
    )
