from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert

from .db import Account, Job, Message, Run, Setting, enqueue, now, uid
from .provider import ProviderError


class Synchronizer:
    def __init__(self, db, provider):
        self.db, self.provider = db, provider

    async def request(self):
        async with self.db.sessions.begin() as s:
            setting = await s.get(Setting, 1, with_for_update=True)
            if setting.value["paused"]:
                return None
            existing = await s.scalar(
                select(Job).where(Job.kind == "sync", Job.state.in_(["ready", "running"]))
            )
            if existing:
                # Explicit manual check can resume an automatic scan even at night.
                run = await s.get(Run, existing.run_id, with_for_update=True)
                run.automatic = False
                await s.execute(update(Job).where(Job.run_id == run.id).values(automatic=False))
                return existing.run_id
            run = Run(id=uid())
            s.add(run)
            await s.flush()
            await enqueue(s, "sync:" + run.id, "sync", "sync", run_id=run.id)
            return run.id

    async def page(self, job):
        if (await self.db.settings())["paused"]:
            return False
        async with self.db.sessions.begin() as s:
            account = await s.get(Account, 1, with_for_update=True)
            if account.start_ms is None:
                account.start_ms = int(now().timestamp() * 1000)
            scan = dict(account.scan)
            cursor, start_ms = account.cursor, account.start_ms
        if not cursor and not scan:
            profile = await self.provider.profile()
            async with self.db.sessions.begin() as s:
                account = await s.get(Account, 1, with_for_update=True)
                account.email = profile["emailAddress"]
                account.scan = {"mode": "full", "head": str(profile["historyId"]), "token": None}
                scan = dict(account.scan)
        mode = scan.get("mode", "history")
        token = scan.get("token")
        try:
            if mode == "full":
                page = await self.provider.list_messages(
                    f"after:{start_ms // 1000 - 1} -in:sent -in:drafts", token
                )
                ids = [m["id"] for m in page.get("messages", [])]
            else:
                page = await self.provider.history(cursor, token)
                ids = [
                    m["message"]["id"] for h in page.get("history", []) for m in h.get("messagesAdded", [])
                ]
        except ProviderError as exc:
            if exc.status == 404 and mode == "history":
                profile = await self.provider.profile()
                async with self.db.sessions.begin() as s:
                    account = await s.get(Account, 1, with_for_update=True)
                    account.scan = {"mode": "full", "head": str(profile["historyId"]), "token": None}
                return False
            if exc.status == 400 and token:
                async with self.db.sessions.begin() as s:
                    account = await s.get(Account, 1, with_for_update=True)
                    account.scan = {**account.scan, "token": None}
                return False
            raise
        async with self.db.sessions.begin() as s:
            for provider_id in set(ids):
                message_id = uid()
                result = await s.execute(
                    insert(Message)
                    .values(id=message_id, account_id=1, provider_id=provider_id, run_id=job.run_id)
                    .on_conflict_do_nothing(index_elements=["account_id", "provider_id"])
                    .returning(Message.id)
                )
                if result.scalar_one_or_none():
                    await enqueue(
                        s, "fetch:" + message_id, "fetch", "fetch", {"message_id": message_id}, job.run_id
                    )
            account = await s.get(Account, 1, with_for_update=True)
            if page.get("nextPageToken"):
                account.scan = {**scan, "mode": mode, "token": page["nextPageToken"]}
                return False
            account.cursor = scan["head"] if mode == "full" else str(page["historyId"])
            account.scan = {}
            if mode == "full":
                return False  # история с head закрывает гонку первоначального сканирования
            run = await s.get(Run, job.run_id)
            run.state = "processing"
            settings = await s.get(Setting, 1, with_for_update=True)
            settings.value = {**settings.value, "last_sync": now().isoformat(), "access": "ok"}
        return True
