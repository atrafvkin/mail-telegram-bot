"""Explicit administrative archive, separate from rules, triage and review/live.

No mail content is fetched. A frozen message-id manifest is never expanded on resume.
Gmail offers no conditional batchModify: external changes between the final read and
the request remain a small unavoidable race. Only INBOX is ever changed here.
"""

import asyncio
import hashlib
import json
from collections import Counter

from sqlalchemy import select, text, update
from sqlalchemy.dialects.postgresql import insert

from .db import Account, InboxArchive, InboxArchiveItem, Message, lock_provider, lock_providers, now, uid
from .provider import ProviderError


def digest(ids):
    return hashlib.sha256("\n".join(sorted(ids)).encode()).hexdigest()


def state_of(metadata):
    return {"labels": metadata["labels"], "history_id": metadata["history_id"]}


class InboxArchiver:
    def __init__(self, db, provider):
        self.db, self.provider = db, provider
        self.read_gate = asyncio.Lock()
        self.next_read = 0.0
        # New Gmail projects: 6000 units/minute/user, metadata GET costs 20.
        # 200 reads/minute leave 2000 units for the normal bot and list/history calls.
        self.read_interval = 0.3

    async def read(self, method, *args):
        for attempt in range(7):
            # Keep large snapshots from bursting the Gmail per-user quota.
            async with self.read_gate:
                clock = asyncio.get_running_loop().time()
                delay = max(0, self.next_read - clock)
                self.next_read = max(clock, self.next_read) + self.read_interval
            if delay:
                await asyncio.sleep(delay)
            try:
                return await method(*args)
            except ProviderError as exc:
                transient = exc.status in {429, 500, 502, 503, 504} or (
                    exc.status == 403 and exc.code in {"userRateLimitExceeded", "rateLimitExceeded"}
                )
                if not transient or attempt == 6:
                    raise
                await asyncio.sleep(2**attempt)

    async def identity(self, expected):
        profile = await self.provider.profile()
        async with self.db.sessions() as s:
            account = await s.get(Account, 1)
            if not expected or profile["emailAddress"] != expected or account.email != expected:
                raise ValueError("аккаунт gmail не совпадает с разрешённым")
        return profile

    async def lock(self, connection):
        await connection.execute(text("select pg_advisory_xact_lock(hashtextextended('inbox-archive:1',0))"))

    async def metadata(self, ids):
        semaphore = asyncio.Semaphore(3)

        async def one(mid):
            async with semaphore:
                try:
                    return mid, await self.read(self.provider.metadata, mid)
                except ProviderError as exc:
                    if exc.status == 404:
                        return mid, {"missing": True}
                    raise

        return dict(await asyncio.gather(*(one(mid) for mid in ids)))

    async def prepare(self, expected, operation_id=None, progress=None):
        async with self.db.engine.begin() as connection:
            await self.lock(connection)
            profile = await self.identity(expected)
            async with self.db.sessions.begin() as s:
                operation = await s.get(InboxArchive, operation_id) if operation_id else None
                if operation_id and not operation:
                    raise ValueError("операция не найдена")
                if not operation:
                    active = await s.scalar(select(InboxArchive).where(InboxArchive.state != "complete"))
                    if active:
                        raise ValueError("сначала продолжите сохранённую операцию по её id")
                    operation = InboxArchive(
                        id=uid(),
                        boundary=now(),
                        start_history=str(profile["historyId"]),
                        scan={"phase": "listing", "pass": 1, "token": None},
                    )
                    s.add(operation)
                    await s.flush()
                operation_id = operation.id
                if operation.frozen_at:
                    return await self.status(operation_id, verify=False)
            if progress:
                progress(
                    {
                        "operation_id": operation_id,
                        "boundary": operation.boundary.isoformat(),
                        "state": "scanning",
                    }
                )
            # Finish all pages twice before the first write. Union plus history closes page drift.
            while True:
                await connection.execute(select(1))
                async with self.db.sessions() as s:
                    operation = await s.get(InboxArchive, operation_id)
                    scan = dict(operation.scan)
                if scan["phase"] != "listing":
                    break
                try:
                    page = await self.read(self.provider.inbox_page, scan.get("token"))
                except ProviderError as exc:
                    if exc.status != 400 or not scan.get("token"):
                        raise
                    # Expired pagination token: restart this read-only sweep, retaining candidates.
                    scan["token"] = None
                    async with self.db.sessions.begin() as s:
                        (await s.get(InboxArchive, operation_id)).scan = scan
                    continue
                ids = [item["id"] for item in page.get("messages", [])]
                await self.candidates(operation_id, ids)
                async with self.db.sessions.begin() as s:
                    operation = await s.get(InboxArchive, operation_id, with_for_update=True)
                    token = page.get("nextPageToken")
                    if token:
                        scan["token"] = token
                    elif scan["pass"] == 1:
                        scan.update({"pass": 2, "token": None})
                    else:
                        scan.update({"phase": "history", "token": None, "changes": {}})
                    operation.scan = scan
            # All label events, not the normal synchronizer's messageAdded-only cursor.
            while scan["phase"] == "history":
                await connection.execute(select(1))
                page = await self.read(self.provider.all_history, operation.start_history, scan.get("token"))
                changes = dict(scan.get("changes", {}))
                for event in page.get("history", []):
                    for key in ("messagesAdded", "messagesDeleted", "labelsAdded", "labelsRemoved"):
                        for item in event.get(key, []):
                            mid = item["message"]["id"]
                            change = dict(changes.get(mid, {}))
                            change["changed"] = True
                            if key == "messagesAdded":
                                change["added"] = True
                            elif key == "messagesDeleted":
                                change["deleted"] = True
                            elif "INBOX" in item.get("labelIds", []):
                                change.setdefault("first_inbox", key)
                            changes[mid] = change
                removed = [
                    mid for mid, value in changes.items() if value.get("first_inbox") == "labelsRemoved"
                ]
                await self.candidates(operation_id, removed)
                scan.update({"changes": changes, "token": page.get("nextPageToken")})
                if not scan["token"]:
                    scan.update({"phase": "freeze", "end_history": str(page["historyId"])})
                async with self.db.sessions.begin() as s:
                    (await s.get(InboxArchive, operation_id)).scan = scan
            await connection.execute(select(1))
            async with self.db.sessions.begin() as s:
                operation = await s.get(InboxArchive, operation_id, with_for_update=True)
                items = list(
                    await s.scalars(
                        select(InboxArchiveItem).where(InboxArchiveItem.archive_id == operation_id)
                    )
                )
                boundary_ms = int(operation.boundary.timestamp() * 1000)
                for item in items:
                    change = scan["changes"].get(item.provider_id, {})
                    meta = item.before
                    if meta.get("missing") or not meta.get("received_ms"):
                        item.state = "unavailable"
                        continue
                    at_start = "INBOX" in meta["labels"]
                    if change.get("first_inbox"):
                        at_start = change["first_inbox"] == "labelsRemoved"
                    item.selected = (
                        at_start and not change.get("added") and meta["received_ms"] <= boundary_ms
                    )
                    if not item.selected:
                        item.state = "excluded"
                    elif "INBOX" not in meta["labels"]:
                        item.state = "already_outside"
                    elif change or set(meta["labels"]) & {"TRASH", "SPAM"}:
                        item.state = "skipped_later"
                    else:
                        item.state = "pending"
                selected = [item.provider_id for item in items if item.selected]
                operation.count, operation.manifest_hash = len(selected), digest(selected)
                operation.frozen_at, operation.state = now(), "prepared"
                operation.result = {"unavailable_during_scan": sum(i.state == "unavailable" for i in items)}
            return await self.status(operation_id, verify=False)

    async def candidates(self, operation_id, ids):
        async with self.db.sessions() as s:
            existing = set(
                await s.scalars(
                    select(InboxArchiveItem.provider_id).where(
                        InboxArchiveItem.archive_id == operation_id,
                        InboxArchiveItem.provider_id.in_(ids),
                    )
                )
            )
        missing = sorted(set(ids) - existing)
        for offset in range(0, len(missing), 100):
            metadata = await self.metadata(missing[offset : offset + 100])
            async with self.db.sessions.begin() as s:
                operation = await s.get(InboxArchive, operation_id, with_for_update=True)
                if operation.frozen_at:
                    raise ValueError("состав операции уже зафиксирован")
                await s.execute(
                    insert(InboxArchiveItem)
                    .values(
                        [
                            {"id": uid(), "archive_id": operation_id, "provider_id": mid, "before": meta}
                            for mid, meta in metadata.items()
                        ]
                    )
                    .on_conflict_do_nothing(index_elements=["archive_id", "provider_id"])
                )

    async def manifest(self, operation_id):
        async with self.db.sessions() as s:
            operation = await s.get(InboxArchive, operation_id)
            items = list(
                await s.scalars(
                    select(InboxArchiveItem)
                    .where(
                        InboxArchiveItem.archive_id == operation_id,
                        InboxArchiveItem.selected.is_(True),
                    )
                    .order_by(InboxArchiveItem.provider_id)
                )
            )
        if (
            not operation
            or not operation.frozen_at
            or operation.count != len(items)
            or operation.manifest_hash != digest(i.provider_id for i in items)
        ):
            raise ValueError("не подтверждён неизменяемый список операции")
        return operation, items

    async def apply(self, expected, operation_id):
        async with self.db.engine.begin() as connection:
            await self.lock(connection)
            await self.identity(expected)
            operation, items = await self.manifest(operation_id)
            async with self.db.sessions.begin() as s:
                (await s.get(InboxArchive, operation_id)).state = "applying"
            pending = [i for i in items if i.state in {"pending", "applying", "error"}]
            # Small batches shorten lock times. The API adapter enforces the hard 1000-id ceiling.
            for offset in range(0, len(pending), 100):
                # Keep the coordinating transaction active during long quota-paced operations.
                await connection.execute(select(1))
                await self.batch(pending[offset : offset + 100], connection)
            await connection.execute(select(1))
            async with self.db.sessions.begin() as s:
                (await s.get(InboxArchive, operation_id)).state = "complete"
        return await self.status(operation_id)

    async def load_batch(self, s, items):
        rows = list(
            await s.scalars(
                select(InboxArchiveItem)
                .where(InboxArchiveItem.id.in_([item.id for item in items]))
                .order_by(InboxArchiveItem.provider_id)
                .with_for_update()
            )
        )
        messages = {
            m.provider_id: m
            for m in await s.scalars(
                select(Message)
                .where(Message.account_id == 1, Message.provider_id.in_([item.provider_id for item in items]))
                .with_for_update()
            )
        }
        return rows, messages

    async def update_message(self, s, item, current, messages=None):
        message = (
            messages.get(item.provider_id)
            if messages is not None
            else await s.scalar(
                select(Message)
                .where(Message.account_id == 1, Message.provider_id == item.provider_id)
                .with_for_update()
            )
        )
        if message:
            # No triage/delivery/revision/generation changes and no card refresh or GPT work.
            message.labels, message.history_id = current["labels"], current["history_id"]

    async def batch(self, items, coordinator=None):
        async with self.db.engine.begin() as locks:
            await lock_providers(locks, 1, [item.provider_id for item in items])
            current = await self.metadata([i.provider_id for i in items])
            ready = []
            async with self.db.sessions.begin() as s:
                locked, messages = await self.load_batch(s, items)
                for item in locked:
                    meta = current[item.provider_id]
                    if meta.get("missing"):
                        item.state, item.problem = "error", "письмо недоступно"
                        item.after = meta
                    elif "INBOX" not in meta["labels"]:
                        if item.state == "applying":
                            item.state = "archived" if item.acknowledged else "reconciled"
                            item.after = meta
                        else:
                            item.state = "already_outside"
                        await self.update_message(s, item, meta, messages)
                    elif meta != item.before or set(meta["labels"]) & {"TRASH", "SPAM"}:
                        item.state, item.after = "skipped_later", meta
                        await self.update_message(s, item, meta, messages)
                    elif item.attempts >= 3:
                        item.state, item.problem = "error", "лимит повторов; требуется проверка"
                    else:
                        ready.append(item)
                batch_id = uid()
                for item in ready:
                    item.state, item.batch_id, item.acknowledged = "applying", batch_id, False
                    item.attempts += 1
                    item.problem = None
            if not ready:
                return
            # A lost advisory-lock connection must stop writes, not silently continue unlocked.
            if coordinator is not None:
                await coordinator.execute(select(1))
            await locks.execute(select(1))
            ids = [item.provider_id for item in ready]
            failure = None
            try:
                await self.provider.batch_modify(ids, [], ["INBOX"])
            except Exception as exc:
                failure = type(exc).__name__
            if failure is None:
                async with self.db.sessions.begin() as s:
                    await s.execute(
                        update(InboxArchiveItem)
                        .where(InboxArchiveItem.id.in_([item.id for item in ready]))
                        .values(acknowledged=True)
                    )
            # A timeout is never followed by another write before a state read.
            after = await self.metadata(ids)
            async with self.db.sessions.begin() as s:
                locked, messages = await self.load_batch(s, ready)
                for item in locked:
                    meta = after[item.provider_id]
                    item.after, item.problem = meta, failure
                    if meta.get("missing"):
                        item.state = "error"
                    elif "INBOX" not in meta["labels"]:
                        item.state = "archived" if item.acknowledged else "reconciled"
                        await self.update_message(s, item, meta, messages)
                    elif meta != item.before:
                        item.state = "skipped_later"
                        await self.update_message(s, item, meta, messages)
                    else:
                        item.state, item.problem = "error", failure or "api не подтвердил удаление inbox"

    async def status(self, operation_id, verify=True):
        operation, items = await self.manifest(operation_id)
        counts = Counter(item.state for item in items)
        result = {
            "operation_id": operation.id,
            "boundary": operation.boundary.isoformat(),
            "selected": operation.count,
            "manifest_hash": operation.manifest_hash,
            "state": operation.state,
            "counts": dict(counts),
        }
        if verify:
            # Every changed message already has an independently read after-state.
            # A complete INBOX enumeration proves membership for the whole manifest
            # without spending another metadata GET for every archived message.
            # Replay changes during pagination so an external re-add is not missed.
            head = str((await self.provider.profile())["historyId"])
            result["other_labels_preserved"] = sum(
                i.state == "archived"
                and "labels" in i.after
                and set(i.after["labels"]) - {"INBOX"} == set(i.before["labels"]) - {"INBOX"}
                for i in items
            )
            result["labels_checked"] = "per_message_after_mutation"
            result["selected_unavailable_at_apply"] = sum(bool(i.after.get("missing")) for i in items)
            inbox, token = set(), None
            while True:
                page = await self.read(self.provider.inbox_page, token)
                inbox.update(item["id"] for item in page.get("messages", []))
                token = page.get("nextPageToken")
                if not token:
                    break
            token = None
            while True:
                page = await self.read(self.provider.all_history, head, token)
                for event in page.get("history", []):
                    for value in event.get("messagesAdded", []):
                        if "INBOX" in value["message"].get("labelIds", []):
                            inbox.add(value["message"]["id"])
                    for value in event.get("labelsAdded", []):
                        if "INBOX" in value.get("labelIds", []):
                            inbox.add(value["message"]["id"])
                    for value in event.get("labelsRemoved", []):
                        if "INBOX" in value.get("labelIds", []):
                            inbox.discard(value["message"]["id"])
                    for value in event.get("messagesDeleted", []):
                        inbox.discard(value["message"]["id"])
                token = page.get("nextPageToken")
                if not token:
                    result["verified_history"] = str(page["historyId"])
                    break
            result["selected_still_inbox"] = len({i.provider_id for i in items} & inbox)
            result["archived_verified_outside"] = sum(
                i.state in {"archived", "reconciled"}
                and i.provider_id not in inbox
                and "INBOX" not in i.after.get("labels", ["INBOX"])
                for i in items
            )
            remaining = await self.metadata(sorted(inbox))
            result["inbox_remaining"] = len(inbox)
            boundary_ms = int(operation.boundary.timestamp() * 1000)
            result["inbox_new_after_boundary"] = sum(
                m.get("received_ms", 0) > boundary_ms for m in remaining.values()
            )
            result["inbox_other"] = len(inbox) - result["inbox_new_after_boundary"]
            async with self.db.sessions.begin() as s:
                row = await s.get(InboxArchive, operation_id)
                row.result = {**row.result, **result, "verified_at": now().isoformat()}
        return result

    async def undo(self, expected, operation_id):
        """Explicit later request only. Unknown attribution and changed history are skipped."""
        async with self.db.engine.begin() as connection:
            await self.lock(connection)
            await self.identity(expected)
            _, items = await self.manifest(operation_id)
            for original in items:
                await connection.execute(select(1))
                if original.state != "archived" or original.undo_state in {
                    "done",
                    "reconciled",
                    "skipped_later",
                }:
                    continue
                async with self.db.engine.begin() as locks:
                    await lock_provider(locks, 1, original.provider_id)
                    current = (await self.metadata([original.provider_id]))[original.provider_id]
                    async with self.db.sessions.begin() as s:
                        item = await s.get(InboxArchiveItem, original.id, with_for_update=True)
                        if (
                            item.undo_state == "applying"
                            and not current.get("missing")
                            and "INBOX" in current["labels"]
                        ):
                            item.undo_state, item.undo_after = "reconciled", current
                            continue
                        if current != item.after or set(current.get("labels", [])) & {"SPAM", "TRASH"}:
                            item.undo_state = "skipped_later"
                            continue
                        item.undo_state = "applying"
                    await connection.execute(select(1))
                    await locks.execute(select(1))
                    await self.provider.batch_modify([original.provider_id], ["INBOX"], [])
                    after = (await self.metadata([original.provider_id]))[original.provider_id]
                    async with self.db.sessions.begin() as s:
                        item = await s.get(InboxArchiveItem, original.id)
                        item.undo_after = after
                        item.undo_state = "done" if "INBOX" in after.get("labels", []) else "error"
                        if not after.get("missing"):
                            await self.update_message(s, item, after)
        _, items = await self.manifest(operation_id)
        return {"operation_id": operation_id, "undo": dict(Counter(i.undo_state for i in items))}


async def command(config, args):
    from .db import Database
    from .gmail import Gmail

    db = Database(config.database_url.get_secret_value(), config.token_encryption_key.get_secret_value())
    provider = Gmail(db)
    admin = InboxArchiver(db, provider)
    try:
        if args.action == "prepare":
            result = await admin.prepare(
                args.account, args.operation, progress=lambda value: print(json.dumps(value), flush=True)
            )
        elif not args.operation:
            raise ValueError("нужен сохранённый id операции")
        elif args.action == "status":
            await admin.identity(args.account)
            result = await admin.status(args.operation)
        elif args.action == "apply":
            result = await admin.apply(args.account, args.operation)
        else:
            result = await admin.undo(args.account, args.operation)
        print(json.dumps(result, ensure_ascii=False), flush=True)
    finally:
        await provider.close()
        await db.engine.dispose()
