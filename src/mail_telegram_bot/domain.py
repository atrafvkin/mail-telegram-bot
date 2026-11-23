import html
import re
from dataclasses import asdict, dataclass, field
from urllib.parse import quote


def normalize(value: str) -> str:
    return " ".join(html.unescape(value).casefold().replace("ё", "е").split())


def contains(value: str, phrase: str) -> bool:
    return re.search(r"(?<!\w)" + re.escape(normalize(phrase)) + r"(?!\w)", normalize(value)) is not None


def address(value: str) -> str:
    """local-part сохраняется: smtp допускает чувствительность к регистру."""
    local, sep, domain = value.strip().rpartition("@")
    if not sep or not local or not domain or any(c.isspace() for c in value):
        raise ValueError("неоднозначный адрес")
    if any(c in value for c in '<>\r\n"(),;'):
        raise ValueError("неподдерживаемая форма адреса")
    return local + "@" + domain.encode("idna").decode().lower()


@dataclass
class Attachment:
    key: str
    name: str
    size: int
    content_type: str
    attachment_id: str | None = None
    inline_data: str | None = None


@dataclass
class Mail:
    provider_id: str
    thread_id: str
    received_ms: int
    labels: list[str]
    history_id: str
    sender: str = ""
    sender_name: str = ""
    subject: str = ""
    text: str = ""
    current_text: str = ""
    headers: dict[str, list[str]] = field(default_factory=dict)
    attachments: list[Attachment] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)
    preserve_layout: bool = False
    html_present: bool = False
    nested_mail: bool = False
    calendar: bool = False
    # 0 plus unknown denotes absent/invalid internalDate; never substitute polling time.
    received_source: str = "internalDate"
    date_header_ms: int | None = None
    display_text: str | None = None
    display_protected: list[str] = field(default_factory=list)
    display_links: list[dict[str, str]] = field(default_factory=list)
    finance_text: str | None = None
    # None denotes a legacy extraction that did not distinguish attachment child parts.
    structured_attachment: bool | None = None

    def header(self, name: str) -> str:
        return " ".join(self.headers.get(name.lower(), []))

    @property
    def incoming(self):
        return not set(self.labels) & {"SENT", "DRAFT"}

    def to_dict(self):
        return asdict(self)

    @classmethod
    def from_dict(cls, value):
        value = dict(value)
        value["attachments"] = [Attachment(**x) for x in value.get("attachments", [])]
        return cls(**value)


@dataclass
class Decision:
    action: str
    rule_id: str
    version: int
    matched: list[str] = field(default_factory=list)
    exceptions: list[str] = field(default_factory=list)
    deliver: bool = True
    unsubscribe: bool = False

    def to_dict(self):
        return asdict(self)


def original_url(account_email: str, message_id: str) -> str:
    return f"https://mail.google.com/mail/u/?authuser={quote(account_email, safe='')}#all/{quote(message_id, safe='')}"
