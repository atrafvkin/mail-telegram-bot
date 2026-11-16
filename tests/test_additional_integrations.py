from conftest import ROOT, job, legacy_plan, live, save_mail
from sqlalchemy import select
from test_end_to_end import drain
from test_security_api import signed_message

from mail_telegram_bot.db import Action, Job, Message, Setting, Trust
from mail_telegram_bot.mime import parse_eml
from mail_telegram_bot.provider import AccessLost
from mail_telegram_bot.runtime import Runtime
from mail_telegram_bot.telegram import Telegram
from mail_telegram_bot.ui import UI


async def test_real_aiogram_adapter_sends_files_replies_buttons_and_silent_flag(tmp_path):
    from aiogram.client.session.base import BaseSession
    from aiogram.types import Message as TelegramMessage

    class Session(BaseSession):
        def __init__(self):
            super().__init__()
            self.requests = []

        async def close(self):
            return None

        async def make_request(self, bot, method, timeout=None):
            self.requests.append(method)
            return TelegramMessage.model_validate(
                {
                    "message_id": len(self.requests),
                    "date": 1700000000,
                    "chat": {"id": 123456, "type": "private"},
                }
            )

        async def stream_content(self, *args, **kwargs):
            yield b"synthetic"

    telegram = Telegram("123456:synthetic_fixture_token_not_a_real_secret", 123456)
    await telegram.bot.session.close()
    session = Session()
    telegram.bot.session = session
    try:
        assert await telegram.text("source text", rows=[[("оставить", "opaque-token")]], silent=False) == 1
        telegram.next_send = 0
        path = tmp_path / "payload"
        path.write_bytes(b"synthetic attachment")
        assert await telegram.document(path, "original-name.bin", reply=1) == 2
        await telegram.edit(1, "source text\nдоставка: complete", [[("архив", "opaque-token-2")]])
        assert session.requests[0].disable_notification is False
        assert session.requests[0].link_preview_options.is_disabled
        assert session.requests[1].reply_parameters.message_id == 1
        assert session.requests[1].document.filename == "original-name.bin"
        assert session.requests[1].document.path == path
        assert session.requests[1].disable_notification is True
    finally:
        await telegram.close()


async def test_successful_trusted_signed_unsubscribe_is_deduplicated(service, monkeypatch):
    import mail_telegram_bot.service as module
    from mail_telegram_bot.unsubscribe import verify_dkim

    await live(service.db)
    raw, dns = signed_message([b"from", b"subject", b"list-unsubscribe", b"list-unsubscribe-post"])
    mail = parse_eml(raw, received_ms=2000)
    message_id = await save_mail(service, mail)
    j = job("unsubscribe", message_id)
    await service.unsubscribe(j)
    async with service.db.sessions.begin() as s:
        trust = await s.scalar(select(Trust))
        trust.enabled = True
    posts = []

    async def raw_download(message_id, path):
        path.write_bytes(raw)

    async def post(url):
        posts.append(url)
        return "запрос отписки отправлен"

    monkeypatch.setattr(service.provider, "raw", raw_download)
    monkeypatch.setattr(module, "verify_dkim", lambda data: verify_dkim(data, dns))
    monkeypatch.setattr(module, "safe_post", post)
    await service.unsubscribe(j)
    await service.unsubscribe(j)
    assert len(posts) == 1
    async with service.db.sessions() as s:
        trust = await s.scalar(select(Trust))
        assert trust.last_sent and trust.attempts == 1


async def test_revoked_oauth_is_visible_and_queue_can_be_retried(service):
    async def revoked():
        raise AccessLost(401, "synthetic revoked")

    service.provider.profile = revoked
    run_id = await service.sync.request()
    runtime = Runtime(service)
    await drain(runtime)
    async with service.db.sessions() as s:
        assert (await s.get(Setting, 1)).value["access"] == "lost"
        failed = await s.scalar(select(Job).where(Job.run_id == run_id, Job.state == "failed"))
        assert failed.error == "AccessLost"
    assert len([x for x in service.telegram.sent if "доступ к gmail потерян" in x.get("text", "")]) == 1


async def test_failed_fetch_remains_visible_then_recovers(service, ordinary):
    service.provider.pages[None] = {"messages": [{"id": "m1"}]}
    await service.sync.request()
    runtime = Runtime(service)
    await drain(runtime)
    async with service.db.sessions() as s:
        row = await s.scalar(select(Message))
        assert row.processing == "pending" and row.problem
    service.provider.add(ordinary)
    await UI(service).command(job("command", command="retry"))
    await drain(runtime)
    async with service.db.sessions() as s:
        row = await s.scalar(select(Message))
        assert row.delivery == "complete" and row.problem is None
        assert (await s.get(Setting, 1)).value["last_success"]


async def test_partial_delivery_exhaustion_remains_visible_and_retry_finishes_only_missing(
    service, monkeypatch
):
    mail = parse_eml((ROOT / "tests/fixtures/attachments.eml").read_bytes(), received_ms=2000)
    message_id = await save_mail(service, mail)
    real_download = service.provider.attachment

    async def broken(message_id, part, path):
        if part.name == "../../inline.png":
            raise ConnectionError("synthetic unavailable")
        return await real_download(message_id, part, path)

    monkeypatch.setattr(service.provider, "attachment", broken)
    await legacy_plan(service, message_id)
    runtime = Runtime(service)
    await drain(runtime)
    async with service.db.sessions() as s:
        assert (await s.get(Message, message_id)).delivery == "partial"
        assert await s.scalar(select(Job).where(Job.kind == "parts", Job.state == "failed"))
    assert len([x for x in service.telegram.sent if x.get("name") == "same.txt"]) == 2
    monkeypatch.setattr(service.provider, "attachment", real_download)
    await UI(service).command(job("command", command="retry"))
    await drain(runtime)
    async with service.db.sessions() as s:
        assert (await s.get(Message, message_id)).delivery == "complete"
    assert len([x for x in service.telegram.sent if x.get("name") == "same.txt"]) == 2


async def test_rule_change_after_prepared_operation_cancels_automatic_mutation(service):
    await live(service.db)
    mail = parse_eml((ROOT / "tests/fixtures/Р1.eml").read_bytes(), received_ms=2000)
    mail.history_id = "10"
    message_id = await save_mail(service, mail)
    async with service.db.sessions.begin() as s:
        from mail_telegram_bot.actions import delta_for

        s.add(
            Action(
                key="prepared",
                message_id=message_id,
                kind="TRASH",
                automatic=True,
                before=await service.provider.state(mail.provider_id),
                delta=delta_for("TRASH", mail.labels),
            )
        )
    await service.actions.set_sender(mail.sender, "SHOW")
    assert (
        await service.actions.perform(message_id, "TRASH", "prepared", automatic=True, rule_guard=True)
        == "superseded"
    )
    assert not service.provider.mutations


async def test_malformed_mime_is_not_reported_as_complete(service):
    mail = parse_eml(
        b"From: synthetic@sender.example\nSubject: sample\nContent-Type: text/plain; charset=not-a-charset\n\ntext",
        received_ms=2000,
    )
    message_id = await save_mail(service, mail)
    await service.delivery.plan(message_id)
    await drain(Runtime(service))
    async with service.db.sessions() as s:
        row = await s.get(Message, message_id)
        assert row.delivery == "partial" and "разбор неполный" in row.problem
    assert any(d["name"] == "оригинал.eml" for x in service.telegram.sent for d in x.get("documents", []))


async def test_code_already_in_trash_is_delivered_without_restoring_mail(service):
    await live(service.db)
    mail = parse_eml(
        (ROOT / "tests/fixtures/code.eml").read_bytes(), provider_id="trashed-code", received_ms=2000
    )
    mail.labels = ["TRASH"]
    service.provider.add(mail)
    await service.sync.request()
    await drain(Runtime(service))
    async with service.db.sessions() as s:
        row = await s.scalar(select(Message))
        assert row.delivery == "complete" and row.labels == ["TRASH"]
    assert not service.provider.mutations
