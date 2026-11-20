import asyncio
import base64
import json
import re
from pathlib import Path

import aiohttp
from google.auth.exceptions import RefreshError
from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials

from .db import Account
from .finance_text import financial_text
from .mime import decode64, header_text, parse_gmail
from .provider import AccessLost, ProviderError

SCOPE = "https://www.googleapis.com/auth/gmail.modify"
API = "https://gmail.googleapis.com/gmail/v1/users/me"
MAX_JSON = 16 * 1024 * 1024
MAX_DOWNLOAD = 128 * 1024 * 1024


async def stream_base64_json(chunks, field: str, target: Path, limit=MAX_DOWNLOAD):
    """gmail base64url strings have no escaping; decode with constant-sized buffers."""
    prefix = b""
    pending = b""
    found = False
    finished = False
    size = 0
    matcher = re.compile(rb'"' + field.encode() + rb'"\s*:\s*"')
    with target.open("wb") as output:
        async for chunk in chunks:
            if finished:
                continue
            if not found:
                prefix += chunk
                match = matcher.search(prefix)
                if not match:
                    if len(prefix) > 65536:
                        raise ProviderError(502, "нет поля данных")
                    continue
                chunk = prefix[match.end() :]
                prefix = b""
                found = True
            end = chunk.find(b'"')
            if end >= 0:
                chunk = chunk[:end]
                finished = True
            if re.search(rb"[^A-Za-z0-9_=-]", chunk):
                raise ProviderError(502, "повреждён base64url")
            pending += chunk
            count = len(pending) if finished else len(pending) // 4 * 4
            if count:
                decoded = base64.urlsafe_b64decode(pending[:count] + b"=" * (-count % 4))
                size += len(decoded)
                if size > limit:
                    raise ProviderError(413, "превышен предел загрузки")
                output.write(decoded)
                pending = pending[count:]
        if not found or not finished:
            raise ProviderError(502, "незавершённая загрузка")


class Gmail:
    def __init__(self, db):
        self.db = db
        self.credentials = None
        self.refresh_lock = asyncio.Lock()
        self.session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=120), trust_env=False)

    async def close(self):
        await self.session.close()

    async def authorization(self):
        async with self.refresh_lock:
            if self.credentials is None:
                async with self.db.sessions() as s:
                    account = await s.get(Account, 1)
                    if not account or not account.token_cipher:
                        raise AccessLost(401, "gmail не подключён; выполните mailbot oauth")
                    info = self.db.decrypt(account.token_cipher)
                self.credentials = Credentials.from_authorized_user_info(info, scopes=[SCOPE])
            if not self.credentials.valid:
                try:
                    await asyncio.to_thread(self.credentials.refresh, Request())
                except RefreshError as exc:
                    self.credentials = None
                    raise AccessLost(401, "oauth отозван или истёк; выполните mailbot oauth") from exc
                async with self.db.sessions.begin() as s:
                    account = await s.get(Account, 1)
                    account.token_cipher = self.db.encrypt(json.loads(self.credentials.to_json()))
            return {"Authorization": f"Bearer {self.credentials.token}"}

    async def request(self, method, path, *, params=None, body=None, target=None, field=None):
        headers = await self.authorization()
        async with self.session.request(
            method, API + path, params=params, json=body, headers=headers, allow_redirects=False
        ) as response:
            if response.status >= 300:
                if response.status == 401:
                    self.credentials = None
                    raise AccessLost(401, "gmail потерял доступ")
                code = "gmail_request_failed"
                try:
                    error = json.loads(await response.content.read(65536)).get("error", {})
                    reasons = {item.get("reason") for item in error.get("errors", [])}
                    for reason in (
                        "userRateLimitExceeded",
                        "rateLimitExceeded",
                        "dailyLimitExceeded",
                        "quotaExceeded",
                    ):
                        if reason in reasons:
                            code = reason
                            break
                except (ValueError, TypeError, AttributeError):
                    pass
                raise ProviderError(response.status, code)
            if target is not None:
                await stream_base64_json(response.content.iter_chunked(65536), field, target)
                return None
            chunks = bytearray()
            async for chunk in response.content.iter_chunked(65536):
                chunks.extend(chunk)
                if len(chunks) > MAX_JSON:
                    raise ProviderError(413, "слишком большой mime-ответ: повторите загрузку после проверки")
            return json.loads(chunks) if chunks else {}

    async def profile(self):
        return await self.request("GET", "/profile")

    async def list_messages(self, query, page_token=None):
        params = {"q": query, "maxResults": "100", "includeSpamTrash": "true"}
        if page_token:
            params["pageToken"] = page_token
        return await self.request("GET", "/messages", params=params)

    async def history(self, cursor, page_token=None):
        params = {"startHistoryId": cursor, "maxResults": "100", "historyTypes": "messageAdded"}
        if page_token:
            params["pageToken"] = page_token
        return await self.request("GET", "/history", params=params)

    async def inbox_page(self, page_token=None):
        params = {"labelIds": "INBOX", "maxResults": "500"}
        if page_token:
            params["pageToken"] = page_token
        return await self.request("GET", "/messages", params=params)

    async def all_history(self, cursor, page_token=None):
        params = {"startHistoryId": cursor, "maxResults": "500"}
        if page_token:
            params["pageToken"] = page_token
        return await self.request("GET", "/history", params=params)

    async def metadata(self, message_id):
        data = await self.request(
            "GET",
            f"/messages/{message_id}",
            params={
                "format": "minimal",
                "fields": "id,labelIds,historyId,internalDate",
            },
        )
        return {
            "labels": sorted(data.get("labelIds", [])),
            "history_id": str(data["historyId"]),
            "received_ms": int(data["internalDate"]),
        }

    async def batch_modify(self, ids, add, remove):
        if not ids or len(ids) > 1000 or len(ids) != len(set(ids)):
            raise ValueError("пакет gmail должен содержать от 1 до 1000 уникальных message id")
        await self.request(
            "POST",
            "/messages/batchModify",
            body={
                "ids": list(ids),
                "addLabelIds": list(add),
                "removeLabelIds": list(remove),
            },
        )

    async def get(self, message_id):
        try:
            data = await self.request("GET", f"/messages/{message_id}", params={"format": "full"})
            return await asyncio.to_thread(parse_gmail, data)
        except ProviderError as exc:
            if exc.status != 413:
                raise
        data = await self.request("GET", f"/messages/{message_id}", params={"format": "metadata"})
        data["payload"] = {
            "mimeType": "text/plain",
            "headers": data.get("payload", {}).get("headers", []),
            "body": {"data": "", "size": 0},
        }
        mail = parse_gmail(data)
        mail.problems.append("mime-ответ превышает предел памяти; доступен исходный файл письма")
        return mail

    async def state(self, message_id):
        data = await self.request(
            "GET", f"/messages/{message_id}", params={"format": "minimal", "fields": "id,labelIds,historyId"}
        )
        return {"labels": sorted(data.get("labelIds", [])), "history_id": str(data["historyId"])}

    async def financial_message(self, message_id):
        # No attachment endpoint, raw EML download, URL fetch, or file decoder is used.
        unavailable = False
        try:
            data = await self.request("GET", f"/messages/{message_id}", params={"format": "full"})
        except ProviderError as exc:
            if exc.status != 413:
                raise
            data = await self.request("GET", f"/messages/{message_id}", params={"format": "metadata"})
            unavailable = True
        payload = data.get("payload", {})
        headers = {h["name"].lower(): header_text(h["value"], []) for h in payload.get("headers", [])}

        def files(part):
            mime = part.get("mimeType", "")
            if (
                part.get("filename")
                or mime == "message/rfc822"
                or mime not in {"text/plain", "text/html"}
                and not mime.startswith("multipart/")
            ):
                return 1
            return sum(files(p) for p in part.get("parts", []))

        return {
            "subject": headers.get("subject", ""),
            "sender": headers.get("from", ""),
            "body": financial_text(payload),
            "attachments_present": bool(files(payload)),
            "received_ms": int(data.get("internalDate") or 0),
            "unavailable_body": unavailable,
            "labels": data.get("labelIds", []),
        }

    async def modify(self, message_id, add, remove):
        await self.request(
            "POST", f"/messages/{message_id}/modify", body={"addLabelIds": add, "removeLabelIds": remove}
        )
        return await self.state(message_id)

    async def trash(self, message_id):
        await self.request("POST", f"/messages/{message_id}/trash", body={})
        return await self.state(message_id)

    async def untrash(self, message_id):
        await self.request("POST", f"/messages/{message_id}/untrash", body={})
        return await self.state(message_id)

    async def attachment(self, message_id, part, target):
        if part.inline_data is not None:
            target.write_bytes(decode64(part.inline_data))
        elif part.attachment_id:
            await self.request(
                "GET", f"/messages/{message_id}/attachments/{part.attachment_id}", target=target, field="data"
            )
        else:
            raise ProviderError(404, "данные вложения отсутствуют")
        if target.stat().st_size != part.size:
            raise ProviderError(502, "неполная загрузка вложения")

    async def raw(self, message_id, target):
        await self.request(
            "GET",
            f"/messages/{message_id}",
            params={"format": "raw", "fields": "raw"},
            target=target,
            field="raw",
        )
