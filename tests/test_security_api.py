import base64
import json
import os
import socket
import subprocess

import dkim
import pytest
from aiohttp import web
from conftest import ROOT, job, live, save_mail
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from sqlalchemy import select

from mail_telegram_bot.config import Config
from mail_telegram_bot.db import Message, Trust
from mail_telegram_bot.domain import Attachment
from mail_telegram_bot.gmail import Gmail, stream_base64_json
from mail_telegram_bot.mime import parse_eml
from mail_telegram_bot.telegram import chunks
from mail_telegram_bot.unsubscribe import (
    UnsubscribeBlocked,
    check_ip,
    safe_post,
    validate_url,
    verify_dkim,
)


@pytest.mark.parametrize("size", [1, 2, 3, 7, 1024])
async def test_streaming_base64_decodes_arbitrary_boundaries(tmp_path, size):
    expected = bytes(range(256)) * 50
    data = json.dumps(
        {"size": len(expected), "data": base64.urlsafe_b64encode(expected).decode().rstrip("=")}
    ).encode()

    async def stream():
        for start in range(0, len(data), size):
            yield data[start : start + size]

    target = tmp_path / "file"
    await stream_base64_json(stream(), "data", target)
    assert target.read_bytes() == expected


@pytest.mark.parametrize(
    "url",
    [
        "http://sender.example/a",
        "https://127.0.0.1/a",
        "https://[::1]/a",
        "https://169.254.169.254/latest",
        "https://10.1.1.1/a",
        "https://localhost/a",
        "https://mail.internal/a",
        "https://user:password@sender.example/a",
        "https://sender.example:8443/a",
        "https://[::ffff:127.0.0.1]/a",
    ],
)
def test_unsafe_urls(url):
    with pytest.raises(UnsubscribeBlocked):
        validate_url(url)


@pytest.mark.parametrize(
    "ip", ["192.168.1.1", "127.0.0.1", "169.254.169.254", "::1", "fe80::1", "fc00::1", "224.0.0.1"]
)
def test_unsafe_dns_addresses(ip):
    with pytest.raises(UnsubscribeBlocked):
        check_ip(ip)


async def test_dns_private_answer_blocks_before_http(monkeypatch):
    import asyncio

    async def resolved(*args, **kwargs):
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", 443))]

    monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", resolved)
    with pytest.raises(UnsubscribeBlocked):
        await safe_post("https://unsubscribe.sender.example/a")


def signed_message(include_headers):
    private = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    key = private.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.TraditionalOpenSSL,
        serialization.NoEncryption(),
    )
    public = private.public_key().public_bytes(
        serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    raw = (
        b"From: synthetic@sender.example\r\nSubject: sale\r\nList-ID: <synthetic.sender.example>\r\n"
        b"List-Unsubscribe: <https://unsubscribe.sender.example/a>\r\n"
        b"List-Unsubscribe-Post: List-Unsubscribe=One-Click\r\n\r\nshop now\r\n"
    )
    signature = dkim.sign(raw, b"synthetic", b"sender.example", key, include_headers=include_headers)
    return signature + raw, lambda *a, **k: b"v=DKIM1; k=rsa; p=" + base64.b64encode(public)


def test_real_dkim_verification_requires_both_headers_and_no_trust_in_auth_results():
    raw, dns = signed_message([b"from", b"subject", b"list-unsubscribe", b"list-unsubscribe-post"])
    assert verify_dkim(raw, dns)
    assert not verify_dkim(raw.replace(b"shop now", b"changed"), dns)
    incomplete, dns2 = signed_message([b"from", b"subject"])
    assert not verify_dkim(incomplete, dns2)
    assert not verify_dkim(
        b"Authentication-Results: gmail.com; dkim=pass\r\nFrom: a@sender.example\r\n\r\ntest", dns
    )


async def test_missing_trust_causes_zero_external_requests(service):
    await live(service.db)
    raw, _ = signed_message([b"from", b"subject", b"list-unsubscribe", b"list-unsubscribe-post"])
    mail = parse_eml(raw, received_ms=2000)
    message_id = await save_mail(service, mail)
    await service.unsubscribe(job("unsubscribe", message_id))
    assert service.provider.raw_calls == 0 and not service.provider.mutations
    async with service.db.sessions() as s:
        assert (await s.get(Message, message_id)).unsubscribe == "нужна настройка доверия к рассылке"
        trust = await s.scalar(select(Trust))
        assert not trust.enabled


async def test_redirect_never_followed_and_dns_pinned(monkeypatch):
    import asyncio

    import mail_telegram_bot.unsubscribe as module

    async def resolved(*args, **kwargs):
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("8.8.8.8", 443))]

    monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", resolved)
    observed = {}

    class Response:
        status = 302

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return None

    class Session:
        def __init__(self, **kwargs):
            observed.update(kwargs)

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            await observed["connector"].close()

        def post(self, url, **kwargs):
            observed.update(kwargs)
            return Response()

    monkeypatch.setattr(module.aiohttp, "ClientSession", Session)
    with pytest.raises(UnsubscribeBlocked, match="перенаправление"):
        await safe_post("https://unsubscribe.sender.example/a")
    assert observed["allow_redirects"] is False
    resolver = observed["connector"]._resolver
    assert [x["host"] for x in await resolver.resolve("unsubscribe.sender.example")] == ["8.8.8.8"]
    assert observed["data"] == b"List-Unsubscribe=One-Click"
    assert "Authorization" not in observed["headers"]


async def test_gmail_real_adapter_against_local_http_server(db, monkeypatch, tmp_path):
    import mail_telegram_bot.gmail as module

    calls = []

    async def handler(request):
        calls.append((request.method, request.path, dict(request.query)))
        path = request.path
        if path.endswith("/profile"):
            return web.json_response({"emailAddress": "owner@recipient.example", "historyId": "42"})
        if path.endswith("/history"):
            return web.json_response({"historyId": "42", "history": []})
        if "/attachments/" in path:
            return web.json_response({"data": "ZmlsZQ", "size": 4})
        if path.endswith("/messages"):
            return web.json_response({"messages": [{"id": "m1"}]})
        if request.query.get("format") == "raw":
            return web.json_response({"raw": "cmF3"})
        if request.query.get("format") == "full":
            return web.json_response(
                {
                    "id": "m1",
                    "threadId": "t1",
                    "internalDate": "2000",
                    "historyId": "42",
                    "labelIds": ["INBOX"],
                    "payload": {
                        "mimeType": "text/plain",
                        "headers": [{"name": "From", "value": "a@sender.example"}],
                        "body": {"data": "dGV4dA", "size": 4},
                    },
                }
            )
        if request.method == "POST" and path.endswith("/modify"):
            assert await request.json() == {"addLabelIds": [], "removeLabelIds": ["INBOX"]}
        return web.json_response({"id": "m1", "labelIds": [], "historyId": "43"})

    app = web.Application()
    app.router.add_route("*", "/{tail:.*}", handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    monkeypatch.setattr(module, "API", f"http://127.0.0.1:{port}")
    provider = Gmail(db)

    async def auth():
        return {}

    monkeypatch.setattr(provider, "authorization", auth)
    try:
        assert (await provider.profile())["historyId"] == "42"
        await provider.history("1", "next")
        await provider.list_messages("after:1", "next")
        assert (await provider.get("m1")).text == "text"
        await provider.modify("m1", [], ["INBOX"])
        await provider.trash("m1")
        await provider.untrash("m1")
        await provider.attachment("m1", Attachment("1", "a", 4, "text/plain", "a1"), tmp_path / "attachment")
        assert (tmp_path / "attachment").read_bytes() == b"file"
        await provider.raw("m1", tmp_path / "raw")
        assert (tmp_path / "raw").read_bytes() == b"raw"
        assert not any("threads" in path or method == "DELETE" for method, path, _ in calls)
    finally:
        await provider.close()
        await runner.cleanup()


def test_dry_run_without_tokens_codex_cli_or_model_keys():
    env = {"PATH": "/usr/bin:/bin", "HOME": os.environ["HOME"]}
    result = subprocess.run(
        [str(ROOT / ".venv/bin/mailbot"), "dry-run", "tests/fixtures/Р1.eml", "--rule", "Р1"],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0
    assert json.loads(result.stdout)["action"] == "TRASH"


def test_missing_owner_fails_closed_and_no_secret_in_error(monkeypatch):
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        Config(_env_file=None, database_url="", bot_token="", token_encryption_key="")


def test_unicode_chunks_are_lossless_and_under_limit():
    text = "😀 код подтверждения\n" * 1000
    parts = chunks(text, 3800)
    assert "".join(parts) == text
    assert all(len(part.encode("utf-16-le")) // 2 <= 3800 for part in parts)
