import re
from pathlib import Path
from typing import Literal
from urllib.parse import unquote, urlsplit

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

from .domain import Decision, Mail, address, contains, normalize


class Condition(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)
    all_of: list["Condition"] | None = Field(None, alias="and")
    any_of: list["Condition"] | None = Field(None, alias="or")
    negate: "Condition | None" = Field(None, alias="not")
    field: Literal["mailing", "subject", "body", "sender", "list_id"] | None = None
    op: Literal["true", "any", "equals"] | None = None
    values: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def shape(self):
        if sum(x is not None for x in (self.all_of, self.any_of, self.negate, self.field)) != 1:
            raise ValueError("условие должно иметь один оператор")
        if self.field and (not self.op or (self.op != "true" and not self.values)):
            raise ValueError("неполное условие")
        if any(not normalize(value) for value in self.values):
            raise ValueError("пустая фраза недопустима")
        if self.field == "mailing" and self.op != "true":
            raise ValueError("mailing поддерживает true")
        if self.field != "mailing" and self.op == "true":
            raise ValueError("true поддерживается только для mailing")
        if not self.field and (self.op or self.values):
            raise ValueError("лишние параметры логического узла")
        return self


class Rule(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str
    name: str
    version: int = Field(ge=1)
    enabled: bool
    priority: int
    action: Literal["SHOW", "TRASH", "ARCHIVE"]
    unsubscribe: bool
    conditions: Condition
    exceptions: Condition


class Catalog(BaseModel):
    model_config = ConfigDict(extra="forbid")
    version: int = Field(ge=1)
    codes: list[str]
    protections: dict[str, list[str]]
    rules: list[Rule]
    address_rules: list[Rule] = Field(default_factory=list)

    @model_validator(mode="after")
    def complete(self):
        if set(self.protections) != {f"З{i}" for i in range(4, 13)} or not self.codes:
            raise ValueError("неполный каталог защиты")
        if any(
            not phrases or any(not normalize(value) for value in phrases)
            for phrases in [self.codes, *self.protections.values()]
        ):
            raise ValueError("пустой защитный словарь")
        ids = [r.id for r in self.rules + self.address_rules]
        if len(set(ids)) != len(ids) or {r.id for r in self.rules} != {f"Р{i}" for i in range(1, 9)}:
            raise ValueError("неполный каталог правил")
        for r in self.rules:
            nodes = r.conditions.all_of
            if r.action != "TRASH" or not nodes or len(nodes) != 3:
                raise ValueError("рекламные правила требуют три условия и trash")
            if {n.field for n in nodes} != {"mailing", "subject", "body"}:
                raise ValueError("обязательны mailing, subject и body")
            if any(n.field in {"subject", "body"} and n.op != "any" for n in nodes):
                raise ValueError("subject и body используют any")
        for rule in self.address_rules:
            nodes = rule.conditions.all_of or [rule.conditions]
            if not any(n.field in {"sender", "list_id"} and n.op == "equals" for n in nodes):
                raise ValueError("адресное правило требует обязательный точный sender или list_id")
        return self


def mailing_marker(mail: Mail) -> bool:
    ids = mail.headers.get("list-id", [])
    if len(ids) == 1 and re.fullmatch(r"[^<>]*<[^\s<>@]+\.[^\s<>@]+>\s*", ids[0]):
        return True
    values = mail.headers.get("list-unsubscribe", [])
    if len(values) != 1:
        return False
    parts = re.findall(r"<([^<>\s]+)>", values[0])
    if not parts or re.sub(r"<[^<>]+>|[\s,]", "", values[0]):
        return False
    for value in parts:
        try:
            url = urlsplit(value)
            if url.scheme not in {"https", "http", "mailto"}:
                return False
            if url.scheme == "mailto" and "@" not in url.path:
                return False
            if url.scheme == "mailto":
                address(unquote(url.path))
            if url.scheme != "mailto" and not url.hostname:
                return False
        except ValueError:
            return False
    return True


def evaluate(node: Condition, mail: Mail) -> tuple[bool, list[str]]:
    if node.all_of is not None or node.any_of is not None:
        results = [evaluate(x, mail) for x in (node.all_of if node.all_of is not None else node.any_of)]
        valid = all(x[0] for x in results) if node.all_of is not None else any(x[0] for x in results)
        return valid, [m for ok, matches in results if ok for m in matches] if valid else []
    if node.negate is not None:
        valid = not evaluate(node.negate, mail)[0]
        return valid, ["not"] if valid else []
    if node.field == "mailing":
        valid = mailing_marker(mail)
        return valid, ["mailing"] if valid else []
    value = {
        "subject": mail.subject,
        "body": mail.current_text,
        "sender": mail.sender,
        "list_id": mail.header("list-id"),
    }[node.field]
    matches = [
        f"{node.field}:{phrase}"
        for phrase in node.values
        if (value == phrase if node.op == "equals" else contains(value, phrase))
    ]
    return bool(matches), matches


class RuleEngine:
    def __init__(self, path: Path):
        self.problem = False
        try:
            self.catalog = Catalog.model_validate(yaml.safe_load(path.read_text()))
        except (OSError, ValueError, yaml.YAMLError):
            self.catalog = None
            self.problem = True

    def decide(self, mail: Mail, sender_rule: dict | None = None) -> Decision:
        try:
            return self._decide(mail, sender_rule)
        except Exception:
            return Decision("SHOW", "rule_error", 1, exceptions=["ошибка проверки правил"])

    def _decide(self, mail: Mail, sender_rule: dict | None) -> Decision:
        if self.problem or mail.problems:
            return Decision("SHOW", "safe_fallback", 1, exceptions=mail.problems or ["повреждён каталог"])
        if sender_rule and sender_rule.get("enabled") and mail.sender == sender_rule["sender"]:
            action = sender_rule["action"]
            return Decision(
                action,
                "sender",
                sender_rule["version"],
                ["точный адрес отправителя"],
                deliver=action == "SHOW",
                unsubscribe=sender_rule.get("unsubscribe", False),
            )
        full = mail.subject + "\n" + mail.current_text
        for phrase in self.catalog.codes:
            if contains(full, phrase):
                return Decision("SHOW", "code", self.catalog.version, exceptions=["защита кода"])
        if "SPAM" in mail.labels:
            return Decision(
                "SPAM", "system_spam", self.catalog.version, ["системная метка spam"], deliver=False
            )
        protections = []
        subject = normalize(mail.subject)
        if mail.header("in-reply-to") or mail.header("references") or subject.startswith(("re:", "ответ:")):
            protections.append("З1")
        if subject.startswith(("fwd:", "fw:", "пересылка:")) or mail.nested_mail:
            protections.append("З2")
        if mail.attachments or mail.calendar:
            protections.append("З3")
        for key, phrases in self.catalog.protections.items():
            if any(contains(full, phrase) for phrase in phrases):
                protections.append(key)
        if protections:
            return Decision("SHOW", "protection", self.catalog.version, exceptions=protections)
        for group in (self.catalog.address_rules, self.catalog.rules):
            matches = []
            for rule in sorted(group, key=lambda x: x.priority):
                ok, features = evaluate(rule.conditions, mail)
                exempt, exceptions = evaluate(rule.exceptions, mail)
                if rule.enabled and ok and not exempt:
                    matches.append((rule, features, exceptions))
            if len({r.action for r, _, _ in matches}) > 1:
                return Decision("SHOW", "conflict", self.catalog.version, exceptions=["конфликт условий"])
            if matches:
                rule, features, exceptions = matches[0]
                return Decision(
                    rule.action,
                    rule.id,
                    rule.version,
                    features,
                    exceptions,
                    rule.action == "SHOW",
                    rule.unsubscribe,
                )
        return Decision("SHOW", "default", self.catalog.version)
