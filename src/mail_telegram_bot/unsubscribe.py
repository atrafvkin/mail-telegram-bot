import asyncio
import ipaddress
import re
import socket
from email import policy
from email.parser import BytesParser
from email.utils import getaddresses
from urllib.parse import urlsplit

import aiohttp
import dkim
from aiohttp.abc import AbstractResolver


class UnsubscribeBlocked(ValueError):
    """запрос не прошёл обязательные проверки."""


def target_url(mail):
    values = mail.headers.get("list-unsubscribe", [])
    post = mail.headers.get("list-unsubscribe-post", [])
    if len(values) != 1 or len(post) != 1 or post[0].strip().lower() != "list-unsubscribe=one-click":
        raise UnsubscribeBlocked("автоматическая отписка недоступна")
    urls = re.findall(r"<([^<>\s]+)>", values[0])
    https = [url for url in urls if urlsplit(url).scheme.lower() == "https"]
    if len(https) != 1 or re.sub(r"<[^<>]+>|[\s,]", "", values[0]):
        raise UnsubscribeBlocked("автоматическая отписка недоступна")
    validate_url(https[0])
    return https[0]


def validate_url(url):
    try:
        if len(url) > 8192:
            raise ValueError("слишком длинный адрес")
        parsed = urlsplit(url)
        host = parsed.hostname
        if (
            parsed.scheme != "https"
            or not host
            or parsed.username
            or parsed.password
            or parsed.fragment
            or parsed.port not in {None, 443}
            or any(c.isspace() for c in url)
        ):
            raise ValueError()
        host = host.encode("idna").decode().rstrip(".").lower()
        if host == "localhost" or host.endswith((".localhost", ".local", ".internal")):
            raise ValueError()
        try:
            check_ip(host)
        except ValueError:
            # ip literals must be validated; domain names are resolved before the request.
            if re.fullmatch(r"[\d.]+", host) or ":" in host:
                raise
        return host
    except ValueError as exc:
        raise UnsubscribeBlocked("небезопасный адрес отписки") from exc


def check_ip(value):
    ip = ipaddress.ip_address(value)
    if ip == ipaddress.ip_address("168.63.129.16") or (
        isinstance(ip, ipaddress.IPv6Address)
        and (ip in ipaddress.ip_network("64:ff9b::/96") or ip in ipaddress.ip_network("64:ff9b:1::/48"))
    ):
        raise UnsubscribeBlocked("служебный адрес или трансляция адреса")
    if (
        not ip.is_global
        or ip.is_multicast
        or ip.is_reserved
        or ip.is_unspecified
        or (isinstance(ip, ipaddress.IPv6Address) and (ip.ipv4_mapped or ip.sixtofour or ip.teredo))
    ):
        raise UnsubscribeBlocked("адрес отписки ведёт во внутреннюю или служебную сеть")
    return str(ip)


class PinnedResolver(AbstractResolver):
    def __init__(self, host, addresses):
        self.host, self.addresses = host, addresses

    async def resolve(self, host, port=443, family=socket.AF_UNSPEC):
        if host.rstrip(".").lower() != self.host:
            raise UnsubscribeBlocked("домен изменился")
        return [
            {
                "hostname": host,
                "host": ip,
                "port": port,
                "family": socket.AF_INET6 if ":" in ip else socket.AF_INET,
                "proto": 0,
                "flags": 0,
            }
            for ip in self.addresses
        ]

    async def close(self):
        return None


def verify_dkim(raw: bytes, dnsfunc=None) -> bool:
    """проверяется конкретная подпись и её h=, а не authentication-results."""
    if len(raw) > 32 * 1024 * 1024:
        return False
    try:
        verifier = dkim.DKIM(raw)
    except (dkim.DKIMException, ValueError):
        return False
    headers = BytesParser(policy=policy.default).parsebytes(raw, headersonly=True)
    senders = getaddresses(headers.get_all("From", []))
    if len(senders) != 1 or "@" not in senders[0][1]:
        return False
    sender_domain = senders[0][1].rpartition("@")[2].lower()
    signatures = [value for name, value in verifier.headers if name.lower() == b"dkim-signature"]
    for index, signature in enumerate(signatures):
        try:
            fields = dkim.util.parse_tag_value(signature)
            signing_domain = fields.get(b"d", b"").decode("ascii").lower()
            if not signing_domain or not (
                sender_domain == signing_domain or sender_domain.endswith("." + signing_domain)
            ):
                continue
            signed = [x.strip().lower() for x in fields.get(b"h", b"").split(b":")]
            if not {b"list-unsubscribe", b"list-unsubscribe-post"}.issubset(signed) or b"l" in fields:
                continue
            if verifier.verify(idx=index, **({"dnsfunc": dnsfunc} if dnsfunc else {})):
                return True
        except (dkim.DKIMException, ValueError):
            continue
    return False


async def safe_post(url):
    host = validate_url(url)
    info = await asyncio.get_running_loop().getaddrinfo(host, 443, type=socket.SOCK_STREAM)
    addresses = sorted({check_ip(item[4][0]) for item in info})
    if not addresses:
        raise UnsubscribeBlocked("dns не вернул адрес")
    # No second DNS lookup: connector uses exactly the validated set, TLS still checks hostname.
    connector = aiohttp.TCPConnector(resolver=PinnedResolver(host, addresses), use_dns_cache=False)
    async with aiohttp.ClientSession(
        connector=connector,
        trust_env=False,
        cookie_jar=aiohttp.DummyCookieJar(),
        timeout=aiohttp.ClientTimeout(total=15, connect=5),
    ) as session:
        async with session.post(
            url,
            data=b"List-Unsubscribe=One-Click",
            allow_redirects=False,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        ) as response:
            if 200 <= response.status < 300:
                return "запрос отписки отправлен"
            if 300 <= response.status < 400:
                raise UnsubscribeBlocked("автоматическая отписка недоступна: перенаправление")
            raise UnsubscribeBlocked(f"автоматическая отписка недоступна: http {response.status}")
