import asyncio
import copy

import pytest
from conftest import FakeProvider, job, live, save_mail
from sqlalchemy import select, text
from sqlalchemy.exc import DBAPIError

from mail_telegram_bot.db import Account, InboxArchiveItem, Message, Setting, lock_message, now
from mail_telegram_bot.gmail import Gmail
from mail_telegram_bot.inbox_archive import InboxArchiver
from mail_telegram_bot.sync import Synchronizer

ACCOUNT = "owner@recipient.example"


class ArchiveProvider(FakeProvider):
    def __init__(self):
        super().__init__()
        self.batch_calls = []
        self.events = []
        self.page_size = 2
        self.fail_after = False
        self.fail_before = False
        self.history_pages = {None: {"historyId": "100", "history": []}}

    async def inbox_page(self, page_token=None):
        self.events.append("list")
        ids = sorted(mid for mid, mail in self.messages.items() if "INBOX" in mail.labels)
        offset = int(page_token or "0")
        page = {"messages": [{"id": mid} for mid in ids[offset : offset + self.page_size]]}
        if offset + self.page_size < len(ids):
            page["nextPageToken"] = str(offset + self.page_size)
        return page

    async def metadata(self, mid):
        value = await self.state(mid)
        return {**value, "received_ms": self.messages[mid].received_ms}

    async def all_history(self, cursor, page_token=None):
        return self.history_pages[page_token]

    async def batch_modify(self, ids, add, remove):
        self.events.append("batch")
        self.batch_calls.append((list(ids), list(add), list(remove)))
        if self.fail_before:
            self.fail_before = False
            raise ConnectionError()
        for mid in ids:
            await self.modify(mid, add, remove)
        if self.fail_after:
            self.fail_after = False
            raise TimeoutError()


def setup(service, ordinary, count=5):
    provider = ArchiveProvider()
    for i in range(count):
        mail = copy.deepcopy(ordinary)
        mail.provider_id = str(i)
        mail.labels = ["INBOX", "UNREAD", "STARRED", "IMPORTANT", f"CATEGORY_{i}"]
        provider.add(mail)
    service.provider = provider
    service.actions.provider = provider
    admin = InboxArchiver(service.db, provider)
    admin.read_interval = 0
    return admin, provider


async def test_freeze_all_pages_and_only_inbox_preserve_cards_and_new_mail(service, ordinary):
    admin, provider = setup(service, ordinary)
    mid = await save_mail(service, provider.messages["0"])
    before_settings = await service.db.settings()
    planned = await admin.prepare(ACCOUNT)
    assert planned["selected"] == 5 and not provider.batch_calls
    assert provider.events == ["list"] * 6
    fresh = copy.deepcopy(ordinary)
    fresh.provider_id, fresh.received_ms = "new", int(now().timestamp() * 1000) + 1000
    provider.add(fresh)
    result = await admin.apply(ACCOUNT, planned["operation_id"])
    assert result["counts"] == {"archived": 5}
    assert result["archived_verified_outside"] == result["other_labels_preserved"] == 5
    assert result["inbox_remaining"] == result["inbox_new_after_boundary"] == 1
    assert provider.batch_calls == [(["0", "1", "2", "3", "4"], [], ["INBOX"])]
    assert before_settings == await service.db.settings()
    async with service.db.sessions() as s:
        message = await s.get(Message, mid)
        assert message.triage_state == "open" and not message.resolved and not message.started
        assert message.generation == message.revision == 0 and message.processing == "loaded"
        assert "INBOX" not in message.labels and "UNREAD" in message.labels
    await admin.apply(ACCOUNT, planned["operation_id"])
    assert len(provider.batch_calls) == 1
    assert not service.telegram.sent


async def test_later_changes_already_outside_and_missing_are_distinct(service, ordinary):
    admin, provider = setup(service, ordinary)
    planned = await admin.prepare(ACCOUNT)
    await provider.modify("0", [], ["INBOX"])
    await provider.modify("1", [], ["UNREAD"])
    await provider.modify("2", ["TRASH"], ["INBOX"])
    del provider.messages["3"]
    result = await admin.apply(ACCOUNT, planned["operation_id"])
    assert result["counts"] == {"already_outside": 2, "skipped_later": 1, "error": 1, "archived": 1}
    assert provider.batch_calls == [(["4"], [], ["INBOX"])]
    assert "INBOX" in provider.messages["1"].labels


async def test_timeout_after_mutation_reconciles_without_replay_and_does_not_claim_attribution(
    service, ordinary
):
    admin, provider = setup(service, ordinary, 2)
    planned = await admin.prepare(ACCOUNT)
    provider.fail_after = True
    result = await admin.apply(ACCOUNT, planned["operation_id"])
    assert result["counts"] == {"reconciled": 2}
    await InboxArchiver(service.db, provider).apply(ACCOUNT, planned["operation_id"])
    assert len(provider.batch_calls) == 1
    await admin.undo(ACCOUNT, planned["operation_id"])
    assert len(provider.batch_calls) == 1  # unknown attribution never enters automatic undo


async def test_lost_coordinator_during_metadata_stops_write_and_resumes_same_operation(
    service, ordinary, monkeypatch
):
    admin, provider = setup(service, ordinary, 2)
    planned = await admin.prepare(ACCOUNT)
    original_lock, original_metadata = admin.lock, provider.metadata
    coordinator_pid = None
    disconnected = False

    async def capture_lock(connection):
        nonlocal coordinator_pid
        await original_lock(connection)
        coordinator_pid = await connection.scalar(text("select pg_backend_pid()"))

    async def disconnect_during_read(mid):
        nonlocal disconnected
        metadata = await original_metadata(mid)
        if not disconnected:
            disconnected = True
            async with service.db.engine.begin() as connection:
                await connection.execute(text("select pg_terminate_backend(:pid)"), {"pid": coordinator_pid})
        return metadata

    monkeypatch.setattr(admin, "lock", capture_lock)
    monkeypatch.setattr(provider, "metadata", disconnect_during_read)
    with pytest.raises(DBAPIError):
        await admin.apply(ACCOUNT, planned["operation_id"])
    assert not provider.batch_calls
    assert all("INBOX" in mail.labels for mail in provider.messages.values())
    result = await admin.apply(ACCOUNT, planned["operation_id"])
    assert result["counts"] == {"archived": 2}
    assert result["manifest_hash"] == planned["manifest_hash"]
    assert len(provider.batch_calls) == 1


async def test_failure_before_mutation_resumes_same_manifest_and_skips_readded_mail(service, ordinary):
    admin, provider = setup(service, ordinary, 2)
    planned = await admin.prepare(ACCOUNT)
    provider.fail_before = True
    result = await admin.apply(ACCOUNT, planned["operation_id"])
    assert result["counts"] == {"error": 2}
    await provider.modify("0", [], ["INBOX"])
    await provider.modify("0", ["INBOX"], [])
    result = await InboxArchiver(service.db, provider).apply(ACCOUNT, planned["operation_id"])
    assert result["counts"] == {"skipped_later": 1, "archived": 1}
    assert provider.batch_calls[-1][0] == ["1"]


async def test_history_reconstructs_start_membership_and_internal_date_boundary(
    service, ordinary, monkeypatch
):
    admin, provider = setup(service, ordinary, 3)
    boundary = now()
    monkeypatch.setattr("mail_telegram_bot.inbox_archive.now", lambda: boundary)
    provider.messages["1"].received_ms = int(boundary.timestamp() * 1000) + 1
    provider.messages["2"].labels.remove("INBOX")
    provider.history_pages[None] = {
        "historyId": "103",
        "history": [
            {"id": "101", "labelsRemoved": [{"message": {"id": "2"}, "labelIds": ["INBOX"]}]},
            {"id": "102", "labelsAdded": [{"message": {"id": "0"}, "labelIds": ["INBOX"]}]},
        ],
    }
    plan = await admin.prepare(ACCOUNT)
    assert plan["selected"] == 1 and plan["counts"] == {"already_outside": 1}
    await admin.apply(ACCOUNT, plan["operation_id"])
    assert not provider.batch_calls


async def test_partial_ack_restart_reconciles_saved_intent(service, ordinary):
    admin, provider = setup(service, ordinary, 2)
    plan = await admin.prepare(ACCOUNT)
    async with service.db.sessions.begin() as s:
        rows = list(await s.scalars(select(InboxArchiveItem)))
        for item in rows:
            item.state, item.acknowledged = "applying", True
    await provider.batch_modify(["0", "1"], [], ["INBOX"])
    result = await InboxArchiver(service.db, provider).apply(ACCOUNT, plan["operation_id"])
    assert result["counts"] == {"archived": 2} and len(provider.batch_calls) == 1


async def test_undo_only_our_exact_changes_preserves_later_user_state(service, ordinary):
    admin, provider = setup(service, ordinary, 2)
    plan = await admin.prepare(ACCOUNT)
    await admin.apply(ACCOUNT, plan["operation_id"])
    await provider.modify("0", [], ["UNREAD"])
    result = await admin.undo(ACCOUNT, plan["operation_id"])
    assert result["undo"] == {"skipped_later": 1, "done": 1}
    assert provider.batch_calls[-1] == (["1"], ["INBOX"], [])
    assert "UNREAD" in provider.messages["1"].labels and "INBOX" not in provider.messages["0"].labels
    await admin.undo(ACCOUNT, plan["operation_id"])
    assert len(provider.batch_calls) == 2


async def test_lock_coordinates_archive_with_existing_message_actions(service, ordinary):
    admin, provider = setup(service, ordinary, 1)
    mid = await save_mail(service, provider.messages["0"])
    plan = await admin.prepare(ACCOUNT)
    async with service.db.sessions.begin() as s:
        await lock_message(s, mid)
        task = asyncio.create_task(admin.apply(ACCOUNT, plan["operation_id"]))
        await asyncio.sleep(0.05)
        assert not task.done() and not provider.batch_calls
    await asyncio.wait_for(task, 3)
    await live(service.db)
    async with service.db.sessions() as s:
        row = await s.get(Message, mid)
        revision = row.revision
    assert (
        await service.actions.perform(mid, "ARCHIVE", "explicit-user-archive", expected_revision=revision)
        == "done"
    )
    assert "UNREAD" not in provider.messages["0"].labels  # normal button semantics retained


async def test_mailbox_guard_manifest_guard_and_batch_limit(service, ordinary):
    admin, provider = setup(service, ordinary)
    with pytest.raises(ValueError):
        await admin.prepare("someone-else@example.com")
    plan = await admin.prepare(ACCOUNT)
    async with service.db.sessions.begin() as s:
        (await s.scalar(select(InboxArchiveItem))).selected = False
    with pytest.raises(ValueError):
        await admin.apply(ACCOUNT, plan["operation_id"])
    assert not provider.batch_calls
    # The adapter validates the API limit before any network request.
    with pytest.raises(ValueError):
        await Gmail.batch_modify(None, list(map(str, range(1001))), [], ["INBOX"])


async def test_archive_batches_and_label_changes_do_not_create_deliveries(service, ordinary):
    admin, provider = setup(service, ordinary, 205)
    provider.page_size = 100
    plan = await admin.prepare(ACCOUNT)
    await admin.apply(ACCOUNT, plan["operation_id"])
    assert [len(c[0]) for c in provider.batch_calls] == [100, 100, 5]
    async with service.db.sessions.begin() as s:
        account = await s.get(Account, 1)
        account.cursor = "100"
    sync = Synchronizer(service.db, provider)
    run_id = await sync.request()
    task = job("sync")
    task.run_id = run_id
    await sync.page(task)
    async with service.db.sessions() as s:
        assert not list(await s.scalars(select(Message)))
        assert (await s.get(Setting, 1)).value["mode"] == "review"


async def test_transient_read_quota_retries_without_writes(service, ordinary, monkeypatch):
    from mail_telegram_bot.provider import ProviderError

    admin, provider = setup(service, ordinary, 1)
    calls, delays = [], []

    async def reading(mid):
        calls.append(mid)
        if len(calls) == 1:
            raise ProviderError(403, "userRateLimitExceeded")
        return await provider.metadata(mid)

    async def sleep(delay):
        delays.append(delay)

    monkeypatch.setattr("mail_telegram_bot.inbox_archive.asyncio.sleep", sleep)
    assert (await admin.read(reading, "0"))["labels"]
    assert calls == ["0", "0"] and delays == [1] and not provider.batch_calls

    async def permanent(mid):
        raise ProviderError(403, "dailyLimitExceeded")

    with pytest.raises(ProviderError):
        await admin.read(permanent, "0")
    assert delays == [1]


async def test_snapshot_resume_keeps_completed_portions_and_original_boundary(service, ordinary, monkeypatch):
    from sqlalchemy import func

    from mail_telegram_bot.db import InboxArchive

    admin, provider = setup(service, ordinary, 205)
    provider.page_size = 500
    original = provider.metadata
    calls = 0

    async def interrupted(mid):
        nonlocal calls
        calls += 1
        if calls == 101:
            raise OSError("synthetic interrupted read")
        return await original(mid)

    monkeypatch.setattr(provider, "metadata", interrupted)
    with pytest.raises(OSError):
        await admin.prepare(ACCOUNT)
    async with service.db.sessions() as s:
        operation = await s.scalar(select(InboxArchive))
        assert not operation.frozen_at
        assert await s.scalar(select(func.count()).select_from(InboxArchiveItem)) == 100
        boundary = operation.boundary
    plan = await admin.prepare(ACCOUNT, operation.id)
    assert plan["selected"] == 205 and plan["boundary"] == boundary.isoformat()
    assert not provider.batch_calls


async def test_final_inbox_verification_replays_external_change_during_pagination(
    service, ordinary, monkeypatch
):
    admin, provider = setup(service, ordinary, 2)
    plan = await admin.prepare(ACCOUNT)
    await admin.apply(ACCOUNT, plan["operation_id"])
    original = provider.inbox_page
    called = False

    async def changing_page(token=None):
        nonlocal called
        page = await original(token)
        if not called:
            called = True
            await provider.modify("0", ["INBOX"], [])
            provider.history_pages[None] = {
                "historyId": "110",
                "history": [{"id": "110", "labelsAdded": [{"message": {"id": "0"}, "labelIds": ["INBOX"]}]}],
            }
        return page

    monkeypatch.setattr(provider, "inbox_page", changing_page)
    result = await admin.status(plan["operation_id"])
    assert result["selected_still_inbox"] == result["inbox_remaining"] == 1
    assert result["archived_verified_outside"] == 1 and len(provider.batch_calls) == 1
