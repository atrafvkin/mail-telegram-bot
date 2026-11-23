import copy
from datetime import UTC, date, datetime
from decimal import Decimal
from types import SimpleNamespace

import pytest
from conftest import job, live, save_mail
from sqlalchemy import select
from test_reports import clean, prepared

from mail_telegram_bot.db import (
    Account,
    FinanceEvent,
    FinanceReport,
    FinanceScan,
    FinanceSource,
    Job,
    Message,
    Run,
    Setting,
    job_origin,
    uid,
)
from mail_telegram_bot.finance import START_MS, Finances
from mail_telegram_bot.finance_extraction import FinanceExtraction, FinanceFact, validate_fact
from mail_telegram_bot.finance_reports import MonthlyReports, due
from mail_telegram_bot.finance_text import candidate, financial_text
from mail_telegram_bot.runtime import Runtime
from mail_telegram_bot.ui import UI


def receipt(**changes):
    values = dict(
        service="Orbit",
        plan="Pro",
        amount="19.99",
        currency="USD",
        occurred_on="2026-11-10",
        kind="charge",
        status="paid",
        regularity="confirmed",
        period="monthly",
        amount_basis="actual_debit",
        service_evidence="Orbit",
        payment_evidence="Payment completed",
        recurring_evidence="Monthly subscription",
        amount_evidence="USD 19.99",
        currency_evidence="USD 19.99",
        date_evidence="2026-11-10",
        reference="orb-123",
        reference_kind="payment",
        reference_issuer="Orbit",
        reference_evidence="Orbit payment orb-123",
        reference_amount=None,
        reference_currency=None,
        uncertainty=[],
    )
    values.update(changes)
    return FinanceFact(**values)


def source(facts=None, **changes):
    facts = facts or [receipt()]
    text = "\n".join(
        dict.fromkeys(
            str(getattr(f, key))
            for f in facts
            for key in (
                "service_evidence",
                "payment_evidence",
                "recurring_evidence",
                "amount_evidence",
                "currency_evidence",
                "date_evidence",
                "reference_evidence",
            )
            if getattr(f, key)
        )
    )
    value = {
        "subject": "Your receipt",
        "sender": "billing@orbit.example",
        "body": text,
        "received_ms": START_MS + 10 * 86400000,
        "attachments_present": True,
        "unavailable_body": False,
        "labels": ["INBOX", "UNREAD"],
    }
    return {**value, **changes}


class Client:
    def __init__(self, results):
        self.responses, self.results, self.calls = self, list(results), []

    async def parse(self, **kwargs):
        self.calls.append(kwargs)
        value = self.results.pop(0)
        if isinstance(value, Exception):
            raise value
        return SimpleNamespace(
            status="completed",
            output=[],
            output_parsed=value,
            usage=SimpleNamespace(input_tokens=50, output_tokens=30, total_tokens=80),
            _request_id=f"req-fixture-{len(self.calls)}",
        )


def install(service, results=()):
    service.config.subscriptions_enabled = True
    service.config.openai_model = "gpt-6-luna"
    service.finance = Finances(service, Client(results))
    service.finance.reader.read_interval = 0
    return service.finance


async def saved(service, provider_id="p1", data=None):
    async with service.db.sessions.begin() as s:
        return await service.finance.save_source(s, provider_id, data or source())


async def record(service, facts, provider_id="p1", data=None):
    data = data or source(facts)
    sid = await saved(service, provider_id, data)
    await service.finance.record(sid, FinanceExtraction(events=facts, needs_review=False, reason=None), data)
    async with service.db.sessions() as s:
        return list(
            await s.scalars(
                select(FinanceEvent).where(FinanceEvent.source_id == sid).order_by(FinanceEvent.position)
            )
        )


@pytest.mark.parametrize(
    "changes",
    [
        {},
        {"payment_evidence": "Благодарим за успешный платёж"},
        {"payment_evidence": "Successful payment for your monthly subscription"},
        {"recurring_evidence": "Nov 10-Dec 10, 2026 Pro plan"},
        {"recurring_evidence": "5 нояб. 2026 г.-5 дек. 2026 г. Premium"},
        {
            "period": "annual",
            "amount": "240.00",
            "amount_evidence": "USD 240.00",
            "currency_evidence": "USD 240.00",
            "recurring_evidence": "Annual subscription",
        },
        {
            "amount": "37.28",
            "amount_evidence": "USD 37.28",
            "currency_evidence": "USD 37.28",
            "recurring_evidence": "Monthly usage billing period",
        },
    ],
)
def test_paid_regular_annual_and_usage(changes):
    fact = receipt(**changes)
    values, _ = validate_fact(fact, source([fact]))
    assert values["state"] == "confirmed" and values["amount"] == Decimal(fact.amount)


@pytest.mark.parametrize(
    "changes",
    [
        {"status": "unpaid"},
        {"status": "failed"},
        {"status": "future"},
        {"status": "hold"},
        {"status": "trial"},
        {"status": "incoming"},
        {"regularity": "not_regular"},
        {"status": "one_time_topup"},
        {"amount_basis": "internal_balance"},
    ],
)
def test_non_expenses_excluded(changes):
    fact = receipt(**changes)
    assert validate_fact(fact, source([fact]))[0]["state"] == "excluded"


@pytest.mark.parametrize(
    "changes",
    [
        {"currency": None, "currency_evidence": "$19.99"},
        {"occurred_on": None, "date_evidence": None},
        {"regularity": "unknown", "recurring_evidence": None},
        {"amount": None, "amount_evidence": None},
        {"service": "Invented", "service_evidence": "Orbit"},
        {"amount": "19.98"},
        {"status": "unknown"},
        {"occurred_on": "2026-11-12"},
        {"amount_basis": "unknown"},
    ],
)
def test_unknown_or_invented_fields_require_review(changes):
    fact = receipt(**changes)
    assert validate_fact(fact, source([receipt()]))[0]["state"] == "review"


@pytest.mark.parametrize(
    "changes,field",
    [
        ({"currency": "USD", "currency_evidence": "$19.99"}, "currency"),
        ({"amount": "99.99"}, "amount"),
        ({"occurred_on": "2026-11-11"}, "occurred_on"),
    ],
)
def test_unproven_model_values_are_not_prefilled_for_owner_confirmation(changes, field):
    fact = receipt(**changes)
    values, _ = validate_fact(fact, source([fact]))
    assert values["state"] == "review"
    assert values[field] is None


def test_quote_and_attachment_payload_never_enters_analysis():
    import base64

    def part(mime, text, **kw):
        return {"mimeType": mime, "body": {"data": base64.urlsafe_b64encode(text.encode()).decode()}, **kw}

    payload = {
        "mimeType": "multipart/mixed",
        "parts": [
            part(
                "text/html",
                '<p>current receipt</p><blockquote>old payment USD 999</blockquote><div style="display:none">hidden 888</div>',
            ),
            part("application/pdf", "private file", filename="receipt.pdf"),
            {"mimeType": "message/rfc822", "parts": [part("text/plain", "nested payment")]},
            part("text/plain", "attachment payment", filename="invoice.txt"),
        ],
    }
    text = financial_text(payload)
    assert text == "current receipt"
    assert candidate("new unknown vendor payment", "")
    assert not candidate("hello", "just an ordinary conversation")


def test_nested_hidden_html_is_removed_without_breaking_text_extraction():
    import base64

    value = (
        "<head><style>p{color:red}</style></head><p>current receipt</p>"
        '<div style="display:none"><span style="color:red">hidden payment</span></div>'
        "<blockquote><blockquote>old receipt</blockquote></blockquote>"
        "<div hidden><span hidden>hidden amount</span></div>"
    )
    payload = {"mimeType": "text/html", "body": {"data": base64.urlsafe_b64encode(value.encode()).decode()}}
    assert financial_text(payload) == "current receipt"


@pytest.mark.parametrize("subject", ["Вы купили Premium", "Carta de pago", "Your plan renewed"])
def test_candidate_filter_includes_purchase_and_other_payment_wording(subject):
    assert candidate(subject, "")


def test_unsubscribe_footer_alone_is_not_a_financial_candidate():
    assert not candidate("New arrivals", "See our collection. Unsubscribe from these emails.")


@pytest.mark.parametrize(
    "payment", ["Not paid", "Payment failed", "You will be charged", "Invoice", "Payment pending"]
)
def test_schema_claim_of_paid_is_not_enough(payment):
    fact = receipt(payment_evidence=payment)
    assert validate_fact(fact, source([fact]))[0]["state"] == "review"


def test_operation_timestamp_uses_moscow_month_boundary():
    fact = receipt(occurred_on="2026-10-31T22:30:00+00:00", date_evidence="2026-10-31T22:30:00+00:00")
    values, _ = validate_fact(fact, source([fact]))
    assert values["state"] == "confirmed" and values["occurred_on"] == date(2026, 11, 1)


async def test_combined_presentation_caches_finance_without_second_model_call(service, ordinary):
    from test_presentation import install as install_presentation
    from test_presentation import response
    from test_workflows import drain_delivery

    from mail_telegram_bot.presentation import CombinedPresentation

    finance = install(service)
    mail = copy.deepcopy(ordinary)
    mail.subject, mail.text, mail.finance_text, mail.received_ms = (
        "Receipt",
        source()["body"],
        source()["body"],
        START_MS + 1000,
    )
    mid = await save_mail(service, mail)
    await service.fetch(job("fetch", mid))
    result = response(mail.text)
    result.output_parsed = CombinedPresentation(
        formatted_body=mail.text,
        summary_sentences_ru=["Отправитель сообщает об оплате подписки."],
        key_points_ru=["Стоимость подписки 19.99 USD."],
        financial_facts=FinanceExtraction(events=[receipt()], needs_review=False, reason=None),
    )
    presentation = install_presentation(service, result)
    await service.delivery.plan(mid)
    await drain_delivery(service, mid)
    async with service.db.sessions() as s:
        row = await s.scalar(select(FinanceSource))
        assert row.state == "extracted" and row.result_cipher
    await finance.analyze(job("finance_analyze", source_id=row.id))
    assert len(presentation.calls) == 1 and not finance.client.calls
    assert presentation.calls[0]["text_format"] is CombinedPresentation
    assert service.telegram.sent and (await service.monthly.snapshot("2026-11"))["charges"] == 1


async def test_finance_backlog_does_not_block_ordinary_summary_or_mail_delivery(service, ordinary):
    from test_workflows import drain_delivery

    from mail_telegram_bot.db import CheckReport

    install(service, [TimeoutError()])
    mail = copy.deepcopy(ordinary)
    mail.subject, mail.text, mail.finance_text, mail.received_ms = (
        "Receipt",
        source()["body"],
        source()["body"],
        START_MS + 1000,
    )
    mid = await save_mail(service, mail)
    async with service.db.sessions.begin() as s:
        run = Run(id=uid(), state="processing")
        s.add(run)
        await s.flush()
        (await s.get(Message, mid)).run_id = run.id
        await service.finance.capture(s, mail)
    await service.delivery.plan(mid)
    await drain_delivery(service, mid)
    async with service.db.sessions.begin() as s:
        jobs = list(await s.scalars(select(Job).where(Job.run_id == run.id)))
        for pending in jobs:
            pending.state = "done"
    await Runtime(service).summaries()
    async with service.db.sessions() as s:
        report = await s.scalar(select(CheckReport))
        assert "обработано: 1 из 1" in report.body
        assert (await s.scalar(select(FinanceSource))).state == "pending"


async def test_cached_analysis_retry_does_not_touch_mail_and_records_api_usage(service):
    facts = FinanceExtraction(events=[receipt()], needs_review=False, reason=None)
    finance = install(service, [TimeoutError(), facts])
    sid = await saved(service)
    with pytest.raises(TimeoutError):
        await finance.analyze(job("finance_analyze", source_id=sid))
    assert await finance.analyze(job("finance_analyze", source_id=sid))
    assert await Finances(service, finance.client).analyze(job("finance_analyze", source_id=sid))
    assert len(finance.client.calls) == 2
    assert not service.provider.mutations and not service.provider.downloads and not service.telegram.sent
    usage = await finance.coverage()
    assert usage["usage"]["total_tokens"] == 80 and usage["unmeasured_calls"] == 1
    request = finance.client.calls[-1]
    assert request["model"] == "gpt-6-luna" and request["store"] is False
    assert "inline_data" not in str(request) and "attachment_id" not in str(request)


async def test_attachment_only_preserves_uncertainty_and_three_attempt_limit(service):
    finance = install(
        service, [FinanceExtraction(events=[], needs_review=True, reason="сумма только во вложении")]
    )
    sid = await saved(service, data=source(body="", subject="Subscription receipt"))
    await finance.analyze(job("finance_analyze", source_id=sid))
    async with service.db.sessions() as s:
        event = await s.scalar(select(FinanceEvent))
        assert event.state == "review" and event.amount is None and event.occurred_on is None
    finance.client = Client([TimeoutError(), TimeoutError(), TimeoutError()])
    other = await saved(service, "p2")
    for _ in range(3):
        with pytest.raises(TimeoutError):
            await finance.analyze(job("finance_analyze", source_id=other))
    assert await finance.analyze(job("finance_analyze", source_id=other))
    assert len(finance.client.calls) == 3


async def test_financial_retry_reuses_job_and_preserves_cached_calls(service):
    finance = install(service)
    sid = await saved(service)
    async with service.db.sessions.begin() as s:
        row = await s.get(FinanceSource, sid)
        row.state, row.attempts, row.calls = "failed", 3, [{"status": "unconfirmed"}]
        original = await s.scalar(select(Job).where(Job.key == "finance-analyze:" + sid))
        original.state, original.attempts, original.error = "failed", 5, "TimeoutError"
        original_id = original.id
    await UI(service).command(job("command", command="retry"))
    async with service.db.sessions.begin() as s:
        row = await s.get(FinanceSource, sid)
        task = await s.get(Job, original_id)
        assert row.state == "pending" and row.attempts == 0
        assert row.calls == [{"status": "unconfirmed"}]
        assert task.state == "ready" and task.attempts == 0 and task.error is None
        assert await finance.retry_failed(s) == 0
        assert len(list(await s.scalars(select(Job).where(Job.kind == "finance_analyze")))) == 1


async def test_two_notices_same_payment_and_two_distinct_identical_payments(service):
    install(service)
    first = (await record(service, [receipt()]))[0]
    duplicate = (await record(service, [receipt()], "p2"))[0]
    separate = (
        await record(
            service, [receipt(reference="orb-124", reference_evidence="Orbit payment orb-124")], "p3"
        )
    )[0]
    assert duplicate.state == "duplicate" and duplicate.duplicate_of == first.id
    assert separate.state == "confirmed"
    assert (await service.monthly.snapshot("2026-11"))["totals"]["USD"]["charged"] == "39.98"


async def test_equal_values_without_reliable_link_are_not_merged_or_double_counted(service):
    install(service)
    fact = receipt(reference=None, reference_evidence=None, reference_issuer=None, reference_kind="unknown")
    await record(service, [fact])
    await record(service, [fact], "p2")
    async with service.db.sessions() as s:
        events = list(await s.scalars(select(FinanceEvent)))
    assert len(events) == 2 and all(e.state == "review" and e.duplicate_of is None for e in events)
    assert (await service.monthly.snapshot("2026-11"))["totals"] == {}


async def test_bank_and_vendor_reference_namespaces_do_not_prove_two_payments(service):
    install(service)
    await record(service, [receipt()])
    bank_notice = receipt(
        reference="bank-456",
        reference_issuer="Example Bank",
        reference_evidence="Example Bank payment bank-456",
    )
    await record(service, [bank_notice], "p2")
    async with service.db.sessions() as s:
        events = list(await s.scalars(select(FinanceEvent)))
    assert len(events) == 2 and all(e.state == "review" for e in events)
    assert (await service.monthly.snapshot("2026-11"))["totals"] == {}


async def test_multiple_payments_exact_currencies_conversion_refund_and_months(service):
    install(service)
    eur = receipt(
        service="Nebula",
        service_evidence="Nebula",
        currency="EUR",
        amount="12.10",
        amount_evidence="EUR 12.10",
        currency_evidence="EUR 12.10",
        reference="neb-1",
        reference_issuer="Nebula",
        reference_evidence="Nebula payment neb-1",
    )
    converted = receipt(
        amount="2000.10",
        currency="RUB",
        amount_evidence="RUB 2000.10",
        currency_evidence="RUB 2000.10",
        reference="orb-2",
        reference_evidence="Orbit payment orb-2",
        reference_amount="20",
        reference_currency="USD",
    )
    refund = receipt(
        kind="refund",
        status="refunded",
        amount="3.99",
        amount_evidence="USD 3.99",
        currency_evidence="USD 3.99",
        payment_evidence="Refund completed",
        reference="refund-1",
        reference_evidence="Orbit refund refund-1",
        reference_kind="refund",
    )
    events = await record(service, [receipt(), eur, converted, refund])
    assert len(events) == 4
    previous = receipt(
        occurred_on="2026-10-31",
        date_evidence="2026-10-31",
        reference="old",
        reference_evidence="Orbit payment old",
    )
    assert (await record(service, [previous], "old"))[0].state == "outside_period"
    # A later email still belongs to the confirmed operation's November, not receipt month.
    late = receipt(
        reference="late",
        reference_evidence="Orbit payment late",
        amount="10",
        amount_evidence="USD 10",
        currency_evidence="USD 10",
    )
    await record(
        service,
        [late],
        "late",
        source([late], received_ms=int(datetime(2026, 12, 3, tzinfo=UTC).timestamp() * 1000)),
    )
    snapshot = await service.monthly.snapshot("2026-11")
    assert snapshot["charges"] == 4 and snapshot["refunds"] == 1
    assert snapshot["totals"]["USD"] == {"charged": "29.99", "refunded": "3.99", "net": "26"}
    assert snapshot["totals"]["EUR"]["net"] == "12.1" and snapshot["totals"]["RUB"]["net"] == "2000.1"
    assert (await service.monthly.snapshot("2026-12"))["totals"] == {}


async def test_capture_before_archive_is_independent_from_mail_run(service, ordinary):
    finance = install(service)
    await live(service.db)
    mail = copy.deepcopy(ordinary)
    mail.subject, mail.text, mail.finance_text, mail.received_ms = (
        "Receipt",
        source()["body"],
        source()["body"],
        START_MS + 1000,
    )
    mid = await save_mail(service, mail)
    run_id = await service.sync.request()
    token = job_origin.set((True, run_id))
    try:
        await service.fetch(job("fetch", mid))
    finally:
        job_origin.reset(token)
    async with service.db.sessions() as s:
        record_source = await s.scalar(select(FinanceSource))
        analysis_job = await s.scalar(select(Job).where(Job.kind == "finance_analyze"))
        assert record_source.content_cipher and analysis_job.run_id is None and not analysis_job.automatic
    await service.actions.perform(mid, "ARCHIVE", "synthetic-archive")
    async with service.db.sessions() as s:
        assert (await s.get(FinanceSource, record_source.id)).content_cipher
    assert finance.client.calls == []


async def test_historical_scan_pagination_resume_overlap_boundary_and_no_mail_writes(service, monkeypatch):
    finance = install(service)
    service.provider.pages = {
        None: {"messages": [{"id": "p1"}, {"id": "p2"}], "nextPageToken": "next"},
        "next": {"messages": [{"id": "p2"}, {"id": "late"}, {"id": "missing"}]},
    }
    sid = await saved(service, "p1")
    scan_id = await finance.start_scan("owner@recipient.example")
    assert await finance.scan(job("finance_scan", scan_id=scan_id)) is False
    assert await finance.start_scan("owner@recipient.example") == scan_id
    assert await finance.scan(job("finance_scan", scan_id=scan_id)) is True
    async with service.db.sessions() as s:
        scan = await s.get(FinanceScan, scan_id)
        sources = list(await s.scalars(select(FinanceSource)))
        account_before = (await s.get(Account, 1)).cursor

    async def fetch(provider_id):
        from mail_telegram_bot.provider import ProviderError

        if provider_id == "missing":
            raise ProviderError(404, "missing")
        return source(received_ms=scan.upper_ms + 1 if provider_id == "late" else START_MS + 2)

    monkeypatch.setattr(service.provider, "financial_message", fetch, raising=False)
    for row in sources:
        await finance.fetch(job("finance_fetch", source_id=row.id))
    async with service.db.sessions() as s:
        assert len(list(await s.scalars(select(FinanceSource)))) == 4
        assert (await s.get(FinanceSource, sid)).scan_id == scan_id
        assert (await s.get(Account, 1)).cursor == account_before
        assert not list(await s.scalars(select(Message)))
    assert not service.provider.mutations and not service.telegram.sent and not service.provider.downloads
    coverage = await finance.coverage()
    assert coverage["states"]["unavailable"] == 1 and coverage["states"]["outside"] == 1


async def test_preview_does_not_cancel_december_schedule_pause_restart_and_report_cleanup(service):
    install(service)
    await record(service, [receipt()])
    async with service.db.sessions.begin() as s:
        s.add(FinanceScan(id=uid(), lower_ms=START_MS, upper_ms=START_MS + 100, state="complete"))
    await service.monthly.request_preview("2026-11")
    task = job("finance_report", month="2026-11", role="preview")
    await service.monthly.send(task)
    await MonthlyReports(service).send(task)
    assert len(service.telegram.sent) == 1 and "предварительный" in service.telegram.sent[0]["text"]
    async with service.db.sessions.begin() as s:
        run = Run(id=uid(), created=due("2026-11"), state="complete")
        s.add(run)
        setting = await s.get(Setting, 1)
        setting.value = {**setting.value, "paused": True}
    await service.monthly.tick(datetime(2026, 12, 1, 7, 5, tzinfo=UTC))
    async with service.db.sessions() as s:
        assert "final" not in (await s.get(FinanceReport, "2026-11")).deliveries
    async with service.db.sessions.begin() as s:
        setting = await s.get(Setting, 1)
        setting.value = {**setting.value, "paused": False}
    await service.monthly.tick(datetime(2026, 12, 1, 7, 5, tzinfo=UTC))
    final = job("finance_report", month="2026-11", role="final")
    await service.monthly.send(final)
    await MonthlyReports(service).send(final)
    assert len(service.telegram.sent) == 2 and "предварительный" not in service.telegram.sent[1]["text"]
    await service.reports.send(await prepared(service))
    await service.reports.send(await prepared(service))
    await clean(service)
    assert 1 not in service.telegram.deleted and 2 not in service.telegram.deleted


async def test_unknown_month_send_never_blindly_retries_and_exact_owner_reply_reconciles(
    service, monkeypatch
):
    from mail_telegram_bot.db import Event

    install(service)
    await service.monthly.request_preview("2026-11")
    original = service.telegram.text

    async def ambiguous(*args, **kwargs):
        await original(*args, **kwargs)
        raise TimeoutError()

    monkeypatch.setattr(service.telegram, "text", ambiguous)
    task = job("finance_report", month="2026-11", role="preview")
    await service.monthly.send(task)
    await MonthlyReports(service).send(task)
    assert len(service.telegram.sent) == 1
    async with service.db.sessions.begin() as s:
        event = Event(
            id=1000,
            cipher=service.db.encrypt(
                {
                    "update_id": 1000,
                    "_bot_id": 777,
                    "message": {
                        "text": "/subscription_report 2026-11 preview",
                        "from": {"id": 123456},
                        "chat": {"id": 123456, "type": "private"},
                        "report_reply": {
                            "from": {"id": 777},
                            "chat": {"id": 123456},
                            "message_id": 1,
                            "text": service.telegram.sent[0]["text"],
                        },
                    },
                }
            ),
        )
        s.add(event)
    await service.monthly.observe(job("finance_observe", event_id=1000))
    async with service.db.sessions() as s:
        assert (await s.get(FinanceReport, "2026-11")).deliveries["preview"]["state"] == "sent"
    await service.monthly.send(task)
    assert len(service.telegram.sent) == 1


async def test_manual_correction_confirmation_exclusion_duplicate_and_late_update(service):
    install(service)
    event = (await record(service, [receipt()]))[0]
    ui = UI(service)
    await service.monthly.request_preview("2026-11")
    await service.monthly.send(job("finance_report", month="2026-11", role="preview"))
    await ui.command(job("command", command="fin_edit", event_id=event.id, revision=0))
    await ui.command(
        job("command", command="fin_edit_save", argument="сумма: 25.10\nвалюта: eur\nдата: 2026-11-12")
    )
    await ui.command(job("command", command="fin_confirm", event_id=event.id, revision=1))
    async with service.db.sessions() as s:
        row = await s.get(FinanceEvent, event.id)
        assert row.manual and row.revision == 2 and row.amount == Decimal("25.10") and row.currency == "EUR"
        assert len(service.db.decrypt(row.history_cipher)) == 2
    await service.monthly.tick()
    await service.monthly.send(job("finance_report", month="2026-11", role="preview"))
    assert len(service.telegram.sent) == 1 and service.telegram.edits
    await service.finance.record(
        event.source_id, FinanceExtraction(events=[receipt()], needs_review=False, reason=None), source()
    )
    assert (await service.monthly.snapshot("2026-11"))["totals"]["EUR"]["net"] == "25.1"
    await ui.command(job("command", command="fin_exclude", event_id=event.id, revision=2))
    assert not (await service.monthly.snapshot("2026-11"))["totals"]
