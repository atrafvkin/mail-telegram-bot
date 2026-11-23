import copy
import os
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pgserver
import pytest
from cryptography.fernet import Fernet
from sqlalchemy import text

from mail_telegram_bot.db import Account, Base, Database, Message, Setting, uid
from mail_telegram_bot.mime import decode64, parse_eml
from mail_telegram_bot.rules import RuleEngine
from mail_telegram_bot.service import Service

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="session")
def database_uri(tmp_path_factory):
    os.environ["LC_ALL"] = "C"
    os.environ["LANG"] = "C"
    server = None
    if os.environ.get("TEST_DATABASE_URL"):
        url = os.environ["TEST_DATABASE_URL"]
    else:
        server = pgserver.get_server(tmp_path_factory.mktemp("pg") / "data", cleanup_mode="delete")
        url = server.get_uri()
    result = subprocess.run(
        [str(ROOT / ".venv/bin/alembic"), "upgrade", "head"],
        cwd=ROOT,
        env={**os.environ, "DATABASE_URL": url},
        capture_output=True,
        text=True,
    )
    if result.returncode:
        raise RuntimeError(result.stderr)
    yield url
    if server:
        server.cleanup()


@pytest.fixture
def config(tmp_path):
    return SimpleNamespace(
        initial_timezone="Europe/Moscow",
        initial_schedule="09:00,19:00",
        owner_user_id=123456,
        owner_chat_id=123456,
        telegram_text_limit=4096,
        telegram_document_limit=50_000_000,
        temp_dir=tmp_path / "tmp",
        content_retention_days=7,
        rules_path=ROOT / "config/rules.yaml",
        port=0,
    )


@pytest.fixture
async def db(database_uri, config):
    db = Database(database_uri, Fernet.generate_key().decode())
    async with db.engine.begin() as conn:
        tables = ", ".join('"' + table.name + '"' for table in Base.metadata.sorted_tables)
        await conn.execute(text(f"TRUNCATE {tables} RESTART IDENTITY CASCADE"))
    await db.bootstrap(config)
    async with db.sessions.begin() as s:
        account = await s.get(Account, 1)
        account.start_ms = 1000
        account.email = "owner@recipient.example"
    yield db
    await db.engine.dispose()


class FakeProvider:
    def __init__(self):
        self.messages = {}
        self.mutations = []
        self.requests = []
        self.histories = {}
        self.pages = {}
        self.head = "100"
        self.crash_after_mutation = False
        self.raw_calls = 0
        self.downloads = []

    def add(self, mail):
        self.messages[mail.provider_id] = copy.deepcopy(mail)

    async def profile(self):
        return {"emailAddress": "owner@recipient.example", "historyId": self.head}

    async def list_messages(self, query, page_token=None):
        self.requests.append(("list", query, page_token))
        result = self.pages.get(page_token, {"messages": [{"id": k} for k in self.messages]})
        if isinstance(result, Exception):
            raise result
        return result

    async def history(self, cursor, page_token=None):
        self.requests.append(("history", cursor, page_token))
        result = self.histories.get((cursor, page_token), {"historyId": self.head})
        if isinstance(result, Exception):
            raise result
        return result

    async def get(self, message_id):
        from mail_telegram_bot.provider import ProviderError

        if message_id not in self.messages:
            raise ProviderError(404, "synthetic missing")
        return copy.deepcopy(self.messages[message_id])

    async def state(self, message_id):
        mail = await self.get(message_id)
        return {"labels": sorted(mail.labels), "history_id": mail.history_id}

    async def modify(self, message_id, add, remove):
        self.mutations.append((message_id, add, remove))
        mail = self.messages[message_id]
        mail.labels = sorted((set(mail.labels) | set(add)) - set(remove))
        mail.history_id = str(int(mail.history_id or "0") + 1)
        if self.crash_after_mutation:
            self.crash_after_mutation = False
            raise ConnectionError("synthetic timeout after successful mutation")
        return await self.state(message_id)

    async def trash(self, message_id):
        return await self.modify(message_id, ["TRASH"], ["INBOX"])

    async def untrash(self, message_id):
        return await self.modify(message_id, [], ["TRASH"])

    async def attachment(self, message_id, part, target):
        self.downloads.append(part.key)
        target.write_bytes(decode64(part.inline_data))

    async def raw(self, message_id, target):
        self.raw_calls += 1
        target.write_bytes(b"From: synthetic@sender.example\r\nSubject: synthetic\r\n\r\nbody")


class FakeTelegram:
    def __init__(self):
        self.sent = []
        self.edits = []
        self.fail_name = None
        self.failed_once = False
        self.deleted = []
        self.marked = []
        self.markups = []

    async def text(self, text, rows=None, reply=None, silent=True):
        self.sent.append({"text": text, "rows": rows, "reply": reply, "silent": silent})
        return len(self.sent)

    async def document(self, path, name, reply):
        if self.fail_name == name and not self.failed_once:
            from aiogram.exceptions import TelegramRetryAfter
            from aiogram.methods import SendDocument

            self.failed_once = True
            raise TelegramRetryAfter(
                method=SendDocument(chat_id=123456, document="test-file"),
                message="synthetic rate limit",
                retry_after=1,
            )
        self.sent.append({"name": name, "bytes": path.read_bytes(), "reply": reply})
        return len(self.sent)

    async def edit(self, message_id, text, rows):
        self.edits.append((message_id, text, rows))
        if 0 < message_id <= len(self.sent):
            self.sent[message_id - 1].update(text=text, rows=rows)

    async def delete(self, message_id):
        self.deleted.append(message_id)

    async def mark_resolved(self, message_id, kind, value):
        self.marked.append((message_id, kind, value))

    async def markup(self, message_id, rows):
        self.markups.append((message_id, rows))

    async def rich(self, blocks, files, rows, reply=None, silent=True):
        documents = [{"name": name, "bytes": path.read_bytes()} for path, name in files]
        rendered = copy.deepcopy(blocks)
        rendered += [
            {"type": "document", "document": {"type": "document", "media": f"file-{len(self.sent)}-{i}"}}
            for i, _ in enumerate(files)
        ]

        def plain(value):
            if isinstance(value, str):
                return value
            if isinstance(value, list):
                return "".join(plain(v) for v in value)
            if value.get("type") == "details":
                return plain(value["summary"]) + "\n" + plain(value["blocks"])
            if value.get("type") == "list":
                return "\n".join(plain(item["blocks"]) for item in value["items"])
            return plain(value.get("text", ""))

        self.sent.append(
            {
                "blocks": copy.deepcopy(blocks),
                "text": "\n".join(plain(b) for b in blocks),
                "documents": documents,
                "rows": rows,
                "reply": reply,
                "silent": silent,
            }
        )
        return len(self.sent), rendered

    async def edit_rich(self, message_id, blocks, rows):
        self.edits.append((message_id, blocks, rows))


@pytest.fixture
def service(db, config):
    return Service(db, FakeProvider(), FakeTelegram(), RuleEngine(config.rules_path), config)


@pytest.fixture
def ordinary():
    mail = parse_eml((ROOT / "tests/fixtures/ordinary.eml").read_bytes(), provider_id="m1", received_ms=2000)
    mail.history_id, mail.thread_id = "10", "old-thread"
    return mail


async def save_mail(service, mail, decision=None):
    service.provider.add(mail)
    async with service.db.sessions.begin() as s:
        row = Message(
            id=uid(),
            provider_id=mail.provider_id,
            sender=mail.sender,
            received_ms=mail.received_ms,
            labels=mail.labels,
            original_labels=mail.labels,
            history_id=mail.history_id,
            content_cipher=service.db.encrypt(mail.to_dict()),
            decision=decision or service.engine.decide(mail).to_dict(),
            processing="loaded",
        )
        s.add(row)
        return row.id


async def live(db):
    async with db.sessions.begin() as s:
        settings = await s.get(Setting, 1)
        settings.value = {**settings.value, "mode": "live"}


async def legacy_plan(service, message_id):
    """Seed the former on-disk delivery format to exercise its migration compatibility."""
    from mail_telegram_bot.db import Part, enqueue
    from mail_telegram_bot.delivery import card_buttons
    from mail_telegram_bot.domain import Mail

    async with service.db.sessions.begin() as s:
        message = await s.get(Message, message_id)
        mail = Mail.from_dict(service.db.decrypt(message.content_cipher))
        rows = await card_buttons(s, message)
        parts = [("card", {"text": mail.text, "rows": rows})]
        parts += [("attachment", {"part": vars(a)}) for a in mail.attachments]
        if mail.html_present or mail.nested_mail or mail.problems:
            parts.append(("raw", {"name": "оригинал.eml"}))
        for i, (kind, content) in enumerate(parts):
            s.add(
                Part(
                    message_id=message_id,
                    part_key=str(i),
                    kind=kind,
                    content_cipher=service.db.encrypt(content),
                    position=i,
                )
            )
        message.started, message.card_type, message.delivery = True, "legacy", "sending"
        await enqueue(s, "legacy-parts:" + message_id, "delivery", "parts", {"message_id": message_id})


def job(kind, message_id=None, **payload):
    return SimpleNamespace(
        id=uid(),
        key=uid(),
        run_id=None,
        kind=kind,
        payload={**({"message_id": message_id} if message_id else {}), **payload},
    )
