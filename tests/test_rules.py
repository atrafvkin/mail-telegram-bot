import copy
from pathlib import Path

import pytest

from mail_telegram_bot.domain import address, contains
from mail_telegram_bot.mime import parse_eml
from mail_telegram_bot.rules import Condition, RuleEngine, evaluate

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def engine():
    return RuleEngine(ROOT / "config/rules.yaml")


@pytest.mark.parametrize("number", range(1, 9))
def test_each_ad_requires_all_three_conditions(engine, number):
    mail = parse_eml((ROOT / f"tests/fixtures/Р{number}.eml").read_bytes())
    decision = engine.decide(mail)
    assert decision.action == "TRASH" and decision.rule_id == f"Р{number}" and decision.unsubscribe
    for field in ("headers", "subject", "current_text"):
        changed = copy.deepcopy(mail)
        setattr(changed, field, {} if field == "headers" else "")
        assert engine.decide(changed).action == "SHOW"


def test_every_protective_phrase_blocks_p1(engine):
    source = parse_eml((ROOT / "tests/fixtures/Р1.eml").read_bytes())
    for rule_id, phrases in engine.catalog.protections.items():
        for phrase in phrases:
            mail = copy.deepcopy(source)
            mail.current_text += "\n" + phrase
            decision = engine.decide(mail)
            assert decision.action == "SHOW" and rule_id in decision.exceptions


@pytest.mark.parametrize(
    "phrase", ["код подтверждения", "verification code", "password reset", "одноразовый код"]
)
def test_codes_old_codes_and_spam_always_show(engine, phrase):
    mail = parse_eml((ROOT / "tests/fixtures/Р1.eml").read_bytes())
    mail.current_text += "\n" + phrase + ": 000000"
    mail.received_ms, mail.labels = 0, ["SPAM"]
    assert engine.decide(mail).rule_id == "code"


@pytest.mark.parametrize("action", ["TRASH", "ARCHIVE", "SHOW"])
def test_sender_priority_over_codes_attachments_and_spam(engine, action):
    mail = parse_eml((ROOT / "tests/fixtures/attachments.eml").read_bytes())
    mail.subject, mail.labels = "verification code", ["SPAM"]
    decision = engine.decide(mail, {"sender": mail.sender, "action": action, "enabled": True, "version": 3})
    assert decision.action == action and decision.rule_id == "sender" and decision.version == 3


def test_not_single_words_headers_sender_category_or_xspam(engine, ordinary):
    ordinary.subject = "wholesale"
    ordinary.current_text = "shop now"
    ordinary.headers["list-id"] = ["<synthetic.sender.example>"]
    ordinary.headers["x-spam"] = ["yes"]
    ordinary.labels = ["INBOX", "CATEGORY_PROMOTIONS"]
    assert engine.decide(ordinary).action == "SHOW"
    assert not contains("wholesale", "sale")
    assert contains("СЧЁТ  на оплату", "счет на оплату")


@pytest.mark.parametrize("header", ["in-reply-to", "references"])
def test_reply_forward_and_unknown_attachments(engine, header):
    mail = parse_eml((ROOT / "tests/fixtures/Р1.eml").read_bytes())
    mail.headers[header] = ["<synthetic@sender.example>"]
    assert "З1" in engine.decide(mail).exceptions
    mail.headers.pop(header)
    mail.subject = "Fwd: " + mail.subject
    assert "З2" in engine.decide(mail).exceptions


def test_malformed_headers_and_quoted_ads_fail_open(engine):
    for raw in [
        b"From: a@sender.example\nFrom: b@sender.example\nSubject: sale\nList-ID: <a.sender.example>\n\nshop now",
        b"From: a@sender.example\nSubject: sale\nList-ID: <a.sender.example>\nContent-Type: text/plain; charset=unknown123\n\nshop now",
        b"From: a@sender.example\nSubject: sale\nList-ID: <a.sender.example>\n\n> shop now",
    ]:
        mail = parse_eml(raw)
        assert mail.problems
        assert engine.decide(mail).action == "SHOW"


def test_bad_catalog_safe_fallback(tmp_path, ordinary):
    path = tmp_path / "bad.yaml"
    path.write_text("rules: [invalid")
    assert RuleEngine(path).decide(ordinary).action == "SHOW"


def test_and_or_not_and_sender_normalization(ordinary):
    condition = Condition.model_validate(
        {
            "and": [
                {"field": "sender", "op": "equals", "values": [ordinary.sender]},
                {"not": {"field": "subject", "op": "any", "values": ["sale"]}},
            ]
        }
    )
    assert evaluate(condition, ordinary)[0]
    assert address("First.Last+tag@EXAMPLE.COM") == "First.Last+tag@example.com"
    assert address("FIRST@example.com") != address("first@example.com")
    assert address("first.last@example.com") != address("firstlast@example.com")


def test_conflict_shows(engine):
    mail = parse_eml((ROOT / "tests/fixtures/Р1.eml").read_bytes())
    rule = engine.catalog.rules[0].model_copy(deep=True)
    second = rule.model_copy(deep=True)
    second.action = "ARCHIVE"
    engine.catalog.address_rules = [rule, second]
    assert engine.decide(mail).rule_id == "conflict"


def test_empty_phrase_is_invalid_configuration():
    with pytest.raises(ValueError):
        Condition.model_validate({"field": "subject", "op": "any", "values": [" "]})


def test_invalid_mailto_is_not_a_technical_mailing_marker(engine):
    mail = parse_eml((ROOT / "tests/fixtures/Р1.eml").read_bytes())
    mail.headers.pop("list-id")
    mail.headers["list-unsubscribe"] = ["<mailto:@sender.example>"]
    assert engine.decide(mail).action == "SHOW"
