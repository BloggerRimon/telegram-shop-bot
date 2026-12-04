"""Regression coverage using synthetic payments and a disposable PostgreSQL schema."""
import asyncio
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import os
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo
import pytest
from telegram.error import NetworkError, RetryAfter

os.environ.setdefault("BOT_TOKEN", "123456:local-test")

import bot
import database
import payment


def invoice():
    record = {
        "uuid": str(uuid4()), "order_id": f"order_{uuid4().hex}",
        "kind": "order", "user_id": 23, "product_id": "test", "qty": 1,
        "usd_amount": 7.60, "invoice_amount": 7.68,
        "pay_currency": "USDT", "pay_amount": "7.80",
    }
    verified = {
        "uuid": record["uuid"], "order_id": record["order_id"], "is_final": True,
        "currency": "USD", "amount": "7.68", "payer_currency": "USDT",
        "payment_amount": "7.80", "payment_status": "paid",
    }
    return record, verified


@pytest.mark.parametrize("change", [
    {"uuid": str(uuid4())}, {"order_id": "other"}, {"is_final": False},
    {"payment_status": "wrong_amount"}, {"currency": "EUR"}, {"amount": "7.60"},
    {"payer_currency": "BTC"}, {"payment_amount": "7.79"}, {"payment_amount": "NaN"},
])
def test_provider_mismatch(change):
    record, confirmed = invoice()
    assert bot.cryptomus_confirmation_matches(record, confirmed)
    assert not bot.cryptomus_confirmation_matches(record, confirmed | change)


def test_verify_keyboard_binds_payment_uuid():
    record, _ = invoice()
    keyboard = payment.payment_request_keyboard("buypay")
    bound = bot.gateway_payment_request_keyboard(record | {"provider": "Cryptomus"}, keyboard)
    assert any(button.callback_data == f"cmpay:verify:{record['uuid']}"
               for row in bound.inline_keyboard for button in row)
    assert any(button.callback_data == "buypay_verify"
               for row in keyboard.inline_keyboard for button in row)


@pytest.fixture
def pg(monkeypatch):
    dsn = os.getenv("CRYPTOMUS_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("requires disposable PostgreSQL")
    schema = "cryptomus_test_" + uuid4().hex
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        monkeypatch.setattr(database, "DATABASE_URL", make_conninfo(dsn, options=f"-c search_path={schema}"))
        monkeypatch.setattr(database, "_state_revision", 0)
        database.init_db()
        try:
            yield
        finally:
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


@pytest.fixture
def shop(pg, monkeypatch):
    stock = [{"raw_line": "test credential one"}, {"raw_line": "test credential two"}]
    monkeypatch.setattr(bot, "PRODUCTS", {"test": {"name": "Test Product", "accounts": stock, "display_stock": 2}})
    for name in ("all_orders", "all_transactions"):
        monkeypatch.setattr(bot, name, [])
    for name in ("user_orders", "user_transactions"):
        monkeypatch.setattr(bot, name, defaultdict(list))
    monkeypatch.setattr(bot, "global_order_id", 100)
    monkeypatch.setattr(bot, "global_tx_id", 100)
    monkeypatch.setattr(bot, "CRYPTOMUS_PROCESSED", set())
    monkeypatch.setattr(bot, "CRYPTOMUS_PAYMENTS", {})
    monkeypatch.setattr(bot, "user_state", {})
    monkeypatch.setattr(bot, "USE_DATABASE", True)
    monkeypatch.setattr(bot, "db", database)
    monkeypatch.setattr(bot, "app_instance", SimpleNamespace(bot=SimpleNamespace(send_message=AsyncMock())))
    monkeypatch.setattr(bot, "alert_cryptomus_review", AsyncMock())
    monkeypatch.setattr(bot, "notify_admin_order", AsyncMock())
    return stock


def test_concurrent_webhook_verify_and_replays(shop, monkeypatch, capsys):
    record, verified = invoice()
    bot.CRYPTOMUS_PAYMENTS[record["uuid"]] = record
    monkeypatch.setattr(bot, "get_cryptomus_status", lambda record: {"result": verified})
    query = SimpleNamespace(message=SimpleNamespace(reply_text=AsyncMock()), answer=AsyncMock())

    async def exercise():
        await asyncio.gather(
            bot.handle_cryptomus_webhook(verified),
            bot.run_cryptomus_manual_verify(query, 23, payment_id=record["uuid"]),
        )
        await bot.handle_cryptomus_webhook(verified)
        await bot.run_cryptomus_manual_verify(query, 23, payment_id=record["uuid"])
        await bot.dispatch_cryptomus_delivery(record["uuid"])

    asyncio.run(exercise())
    assert len(shop) == len(bot.all_orders) == len(bot.all_transactions) == 1
    sends = bot.app_instance.bot.send_message.await_args_list
    assert len(sends) == 2  # One credential message and one receipt.
    assert sum("test credential one" in call.kwargs["text"] for call in sends) == 1
    bot.alert_cryptomus_review.assert_not_awaited()
    assert "Cryptomus duplicate verification ignored" in capsys.readouterr().out
    assert len(database.load_state()["PRODUCTS"]["test"]["accounts"]) == 1


def test_webhook_paid_flag_cannot_override_server_lookup(shop, monkeypatch):
    record, verified = invoice()
    bot.CRYPTOMUS_PAYMENTS[record["uuid"]] = record
    monkeypatch.setattr(bot, "get_cryptomus_status", lambda record: {
        "result": verified | {"payment_status": "check", "is_final": False},
    })
    with pytest.raises(RuntimeError, match="could not be settled"):
        asyncio.run(bot.handle_cryptomus_webhook(verified))
    assert len(shop) == 2
    assert not bot.all_orders
    bot.alert_cryptomus_review.assert_awaited_once()


def test_verify_already_in_progress_is_logged_without_alert(shop, capsys):
    record, _ = invoice()
    bot.CRYPTOMUS_PAYMENTS[record["uuid"]] = record
    bot.user_state[23] = {"verify_in_progress": True}
    query = SimpleNamespace(answer=AsyncMock())
    asyncio.run(bot.run_cryptomus_manual_verify(query, 23, payment_id=record["uuid"]))
    query.answer.assert_awaited_once()
    bot.alert_cryptomus_review.assert_not_awaited()
    assert "verification already in progress" in capsys.readouterr().out


def test_actionable_failure_uses_same_incident_for_repeated_events(shop, monkeypatch):
    record, _ = invoice()
    bot.CRYPTOMUS_PAYMENTS[record["uuid"]] = record
    query = SimpleNamespace(message=SimpleNamespace(reply_text=AsyncMock()), answer=AsyncMock())
    monkeypatch.setattr(bot, "get_cryptomus_status", lambda record: {"result": {"payment_status": "wrong_amount"}})

    async def exercise():
        await bot.handle_cryptomus_webhook(record | {"status": "cancel"})
        bot.alert_cryptomus_review.assert_not_awaited()
        await bot.handle_cryptomus_webhook(record | {"status": "wrong_amount"})
        await bot.run_cryptomus_manual_verify(query, 23, payment_id=record["uuid"])

    asyncio.run(exercise())
    assert [call.args[0] for call in bot.alert_cryptomus_review.await_args_list] == ["payment_mismatch"] * 2
    assert not bot.all_orders


def test_admin_alerts_deduplicate_across_calls_and_recipients(pg, monkeypatch):
    record, _ = invoice()
    uid = record["uuid"]
    telegram = SimpleNamespace(send_message=AsyncMock())
    monkeypatch.setattr(bot, "USE_DATABASE", True)
    monkeypatch.setattr(bot, "db", database)
    monkeypatch.setattr(bot, "ADMIN_IDS", {81, 82})
    monkeypatch.setattr(bot, "app_instance", SimpleNamespace(bot=telegram))

    async def exercise():
        await asyncio.gather(
            bot.alert_cryptomus_review("delivery_review", "failed delivery", uid),
            bot.alert_cryptomus_review("delivery_review", "stuck delivery", uid),
        )
        await bot.alert_cryptomus_review("fulfillment_conflict", "conflicting claim", uid)
        await asyncio.gather(bot.process_cryptomus_admin_alerts(), bot.process_cryptomus_admin_alerts())

    asyncio.run(exercise())
    assert sorted(call.kwargs["chat_id"] for call in telegram.send_message.await_args_list) == [81, 81, 82, 82]
    with ThreadPoolExecutor(max_workers=2) as pool:
        claimed = list(pool.map(lambda _: database.enqueue_cryptomus_admin_alert(
            uid, "payment_mismatch", 81, "mismatch"), range(2)))
    assert sorted(claimed) == [False, True]
    with ThreadPoolExecutor(max_workers=2) as pool:
        claims = list(pool.map(lambda _: database.claim_cryptomus_admin_alert(), range(2)))
    assert sum(claim is not None for claim in claims) == 1


def admin_alert_state():
    with database.get_conn() as conn:
        return conn.execute("SELECT state, attempts FROM cryptomus_admin_alerts").fetchone()


def make_admin_alert_due():
    with database.get_conn() as conn:
        conn.execute("UPDATE cryptomus_admin_alerts SET next_attempt_at = NOW()")


def test_alert_retries_definite_failures_and_sends_once(shop):
    uid = invoice()[0]["uuid"]
    database.enqueue_cryptomus_admin_alert(uid, "delivery_review", 81, "failed delivery")
    connect_failure = NetworkError("synthetic connection failure")
    connect_failure.__cause__ = httpx.ConnectTimeout("synthetic timeout")
    send = bot.app_instance.bot.send_message
    send.side_effect = [RetryAfter(1), connect_failure, None]
    for attempt in (1, 2):
        asyncio.run(bot.process_cryptomus_admin_alerts())
        assert admin_alert_state() == ("ready", attempt)
        assert database.claim_cryptomus_admin_alert() is None
        make_admin_alert_due()
    asyncio.run(bot.process_cryptomus_admin_alerts())
    assert admin_alert_state() == ("sent", 3)
    assert not database.enqueue_cryptomus_admin_alert(uid, "delivery_review", 81, "same incident")
    asyncio.run(bot.process_cryptomus_admin_alerts())
    assert send.await_count == 3


def test_cutover_gate_releases_with_lock_session(pg):
    assert not database.bot_cutover_held()
    with database.get_conn() as conn:
        conn.execute("SELECT pg_advisory_lock(hashtext('telegram-shop-bot:production-cutover'))")
        assert database.bot_cutover_held()
    assert not database.bot_cutover_held()


@pytest.mark.parametrize("mode, expected", [("ambiguous", "review"), ("crash", "review"), ("exhausted", "failed")])
def test_alert_stops_unsafe_or_exhausted_retries(shop, mode, expected):
    uid = invoice()[0]["uuid"]
    database.enqueue_cryptomus_admin_alert(uid, "delivery_review", 81, "failed delivery")
    send = bot.app_instance.bot.send_message
    if mode == "crash":
        assert database.claim_cryptomus_admin_alert()
        make_admin_alert_due()
    elif mode == "ambiguous":
        send.side_effect = NetworkError("synthetic ambiguous response")
    else:
        send.side_effect = RetryAfter(1)
        for _ in range(3):
            asyncio.run(bot.process_cryptomus_admin_alerts())
            make_admin_alert_due()
    asyncio.run(bot.process_cryptomus_admin_alerts())
    assert admin_alert_state() == (expected, 4 if mode == "exhausted" else 1)
    assert database.claim_cryptomus_admin_alert() is None


def test_historical_ledger_blocks_replay_without_processed_marker(shop):
    record, verified = invoice()
    bot.all_transactions.append({
        "status": "Completed", "meta": {"provider": "Cryptomus", "payment_id": record["uuid"]},
    })
    assert bot.allocate_cryptomus_order(record, verified) == "duplicate"
    assert len(shop) == 2
    assert not bot.all_orders


@pytest.mark.parametrize("shared_field", ["uuid", "order_id"])
def test_cross_order_claim_conflict_alerts_without_delivery(shop, shared_field):
    first, confirmed = invoice()
    assert bot.allocate_cryptomus_order(first, confirmed) == "created"
    conflicting_payment, second_confirmation = invoice()
    conflicting_payment[shared_field] = first[shared_field]
    second_confirmation[shared_field] = first[shared_field]
    outcome = asyncio.run(bot.finalize_cryptomus_record(conflicting_payment, second_confirmation))
    assert outcome == {"outcome": "conflict"}
    bot.alert_cryptomus_review.assert_awaited_once()
    assert bot.alert_cryptomus_review.await_args.args[0] == "fulfillment_conflict"
    expected = "payment_reuse" if shared_field == "uuid" else None
    assert bot.alert_cryptomus_review.await_args.kwargs["problem_kind"] == expected
    bot.app_instance.bot.send_message.assert_not_awaited()
    assert len(shop) == len(bot.all_orders) == 1


def test_database_uuid_and_binding_unique_under_concurrency(pg):
    record, _ = invoice()
    key = record["uuid"], record["order_id"]
    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(lambda oid: database.settle_cryptomus_order(*key, oid, {}, {}), (1, 2)))
    assert sorted(outcomes) == ["created", "duplicate"]
    assert database.settle_cryptomus_order(key[0], "other", 3, {}, {}) == "conflict"
    assert database.settle_cryptomus_order(str(uuid4()), key[1], 4, {}, {}) == "conflict"
    with ThreadPoolExecutor(max_workers=2) as pool:
        claims = list(pool.map(database.claim_cryptomus_delivery, (key[0], key[0])))
    assert sum(claim is not None for claim in claims) == 1


def test_stale_snapshot_rolls_back_claim_and_stock(shop, monkeypatch):
    first, first_result = invoice()
    second, second_result = invoice()
    assert bot.allocate_cryptomus_order(first, first_result) == "created"
    monkeypatch.setattr(database, "_state_revision", 0)
    with pytest.raises(RuntimeError, match="state changed"):
        bot.allocate_cryptomus_order(second, second_result)
    assert len(shop) == len(bot.all_orders) == 1
    assert database.ready_cryptomus_deliveries() == [first["uuid"]]
    assert second["uuid"] not in bot.CRYPTOMUS_PROCESSED


def test_confirmed_rejection_retries_original_stock(shop):
    record, result = invoice()
    assert bot.allocate_cryptomus_order(record, result) == "created"
    send = bot.app_instance.bot.send_message
    send.side_effect = [RetryAfter(1), None, None]
    asyncio.run(bot.dispatch_cryptomus_delivery(record["uuid"]))
    with database.get_conn() as conn:
        conn.execute("UPDATE cryptomus_order_deliveries SET next_attempt_at = NOW()")
    assert database.ready_cryptomus_deliveries() == [record["uuid"]]
    asyncio.run(bot.dispatch_cryptomus_delivery(record["uuid"]))
    assert send.await_args_list[0] == send.await_args_list[1]
    assert database.ready_cryptomus_deliveries() == []
    assert len(shop) == len(bot.all_orders) == 1


def test_ambiguous_send_and_interrupted_send_are_never_replayed(shop):
    first, first_result = invoice()
    second, second_result = invoice()
    assert bot.allocate_cryptomus_order(first, first_result) == "created"
    assert bot.allocate_cryptomus_order(second, second_result) == "created"
    send = bot.app_instance.bot.send_message
    send.side_effect = NetworkError("synthetic network failure")
    asyncio.run(bot.dispatch_cryptomus_delivery(first["uuid"]))
    asyncio.run(bot.dispatch_cryptomus_delivery(first["uuid"]))
    assert send.await_count == 1
    bot.alert_cryptomus_review.assert_awaited_once()
    assert bot.alert_cryptomus_review.await_args.args[0] == "delivery_review"
    assert database.claim_cryptomus_delivery(second["uuid"])
    with database.get_conn() as conn:
        conn.execute("UPDATE cryptomus_order_deliveries SET next_attempt_at = NOW()")
    assert database.flag_interrupted_cryptomus_deliveries() == [second["uuid"]]
    assert database.flag_interrupted_cryptomus_deliveries() == []
    assert database.ready_cryptomus_deliveries() == []
    assert len(shop) == 0

@pytest.mark.parametrize(("incident", "problem_kind", "paid", "currency", "problem", "difference"), [
    ("payment_mismatch", "amount", "4.50", "USD", "Underpaid", "$0.50"),
    ("overpaid", None, "5.25", "USD", "Overpaid", "$0.25"),
    ("payment_mismatch", "amount", "0.01", "BTC", "Incorrect Payment Amount", None),
    ("payment_mismatch", "identity_mismatch", "4.50", "USD", "Invoice or Payment Identity Mismatch", None),
    ("verification_failed", None, None, "USD", "Payment Verification Failed", None),
    ("payment_failure", None, None, "USD", "Payment Processing Failed", None),
    ("refund_failure", None, None, "USD", "Refund Failed", None),
    ("payment_locked", None, None, "USD", "Payment Locked", None),
    ("inventory_unavailable", None, "5.00", "USD", "Inventory Unavailable", "$0.00"),
    ("delivery_review", None, None, "USD", "Delivery Requires Review", None),
    ("fulfillment_conflict", None, "5.00", "USD", "Payment or Order Claim Conflict", "$0.00"),
    ("fulfillment_conflict", "payment_reuse", "5.00", "USD", "Duplicate Payment", "$0.00"),
])
def test_admin_alert_html(monkeypatch, incident, problem_kind, paid, currency, problem, difference):
    record, result = invoice()
    record.update(pay_amount="5.00", pay_currency="USD")
    result.update(payment_amount=paid, payer_currency=currency, txid="private-transaction")
    if problem_kind == "identity_mismatch":
        result["order_id"] = "unrelated-order"
    monkeypatch.setattr(bot, "user_profiles", {
        23: {"first_name": "<John>", "last_name": "Smith & Co", "username": "john_smith"},
    })
    text = bot.render_cryptomus_admin_alert(incident, record, result, problem_kind=problem_kind)
    assert f"<b>Problem:</b> {problem}" in text
    assert "&lt;John&gt; Smith &amp; Co" in text
    assert '<a href="https://t.me/john_smith">@john_smith</a>' in text
    assert "<code>23</code>" in text
    assert "<b>Required:</b> $5.00" in text
    assert (f"<b>Difference:</b> {difference}" in text) if difference else ("Difference:" not in text)
    assert "<b>Paid:</b> N/A" in text if paid is None or problem_kind == "identity_mismatch" else "<b>Paid:</b> N/A" not in text
    assert ("Possible payment reuse" in text) == (incident == "fulfillment_conflict" and problem_kind is None)
    assert ("Yes (used on another order)" in text) == (problem_kind == "payment_reuse")
    assert record["uuid"] not in text
    assert "private-transaction" not in text


@pytest.mark.parametrize("username", [None, 'bad"><b>inject</b>'])
def test_admin_alert_missing_or_invalid_username(monkeypatch, username):
    monkeypatch.setattr(bot, "user_profiles", {23: {"first_name": "John", "username": username}})
    text = bot.render_cryptomus_admin_alert("verification_failed", {"user_id": "23"})
    assert "<b>Name:</b> John" in text
    assert "<b>Username:</b> N/A" in text
    assert "<b>User ID:</b> <code>23</code>" in text
    assert "<b>Required:</b> N/A" in text
    text = bot.render_cryptomus_admin_alert("verification_failed", {})
    assert "<b>User ID:</b> N/A" in text
    assert "<b>Name:</b> N/A" in text


def test_admin_overpayment_webhook_replay_queues_one_alert(pg, monkeypatch):
    record, result = invoice()
    result.update(payment_status="paid_over", payment_amount="8.01")
    send = AsyncMock()
    monkeypatch.setattr(bot, "USE_DATABASE", True)
    monkeypatch.setattr(bot, "ADMIN_IDS", [81])
    monkeypatch.setattr(bot, "CRYPTOMUS_PAYMENTS", {record["uuid"]: record})
    monkeypatch.setattr(bot, "CRYPTOMUS_PROCESSED", {record["uuid"]})
    monkeypatch.setattr(bot, "get_cryptomus_status", lambda _: {"result": result})
    monkeypatch.setattr(bot, "allocate_cryptomus_order", lambda *_: (
        "duplicate" if record["uuid"] in bot.CRYPTOMUS_PROCESSED else "created"
    ))
    monkeypatch.setattr(bot, "app_instance", SimpleNamespace(bot=SimpleNamespace(send_message=send)))

    async def exercise():
        await bot.handle_cryptomus_webhook(result)
        assert database.claim_cryptomus_admin_alert() is None
        bot.CRYPTOMUS_PROCESSED.clear()
        await asyncio.gather(bot.handle_cryptomus_webhook(result), bot.handle_cryptomus_webhook(result))
        await bot.process_cryptomus_admin_alerts()

    asyncio.run(exercise())
    send.assert_awaited_once()
    assert send.call_args.kwargs["parse_mode"] == "HTML"
    assert "<b>Problem:</b> Overpaid" in send.call_args.kwargs["text"]
    assert "<b>Difference:</b> 0.21 USDT" in send.call_args.kwargs["text"]


@pytest.mark.parametrize("error", [RuntimeError, TimeoutError])
def test_provider_lookup_failure_queues_review_and_preserves_webhook_failure(pg, monkeypatch, error):
    record, result = invoice()
    send = AsyncMock()
    monkeypatch.setattr(bot, "CRYPTOMUS_PAYMENTS", {record["uuid"]: record})
    monkeypatch.setattr(bot, "USE_DATABASE", True)
    monkeypatch.setattr(bot, "ADMIN_IDS", [81])
    monkeypatch.setattr(bot, "app_instance", SimpleNamespace(bot=SimpleNamespace(send_message=send)))

    def fail_lookup(_):
        raise error("provider error with private diagnostics")

    monkeypatch.setattr(bot, "get_cryptomus_status", fail_lookup)

    async def exercise():
        for _ in range(2):
            with pytest.raises(error):
                await bot.handle_cryptomus_webhook(result)
        await bot.process_cryptomus_admin_alerts()

    asyncio.run(exercise())
    send.assert_awaited_once()
    text = send.call_args.kwargs["text"]
    assert "CRYPTOMUS PAYMENT VERIFICATION PENDING" in text
    assert "<b>Reported Paid:</b> 7.8 USDT" in text
    assert "replacement promo or refund" in text
    keyboard = send.call_args.kwargs["reply_markup"]
    assert keyboard.inline_keyboard[0][0].callback_data == f"cmcheck:{record['uuid']}"
    assert "private diagnostics" not in text

@pytest.mark.parametrize("settlement_path", ["callback", "admin"])
def test_nonfinal_payment_later_credits_once_and_alerts_once(pg, monkeypatch, settlement_path):
    record, verified = invoice()
    record.update(kind="deposit", usd_amount=11.85, pay_amount="0.021085", pay_currency="BNB")
    verified.update(payment_amount="0.021085", payer_currency="BNB")
    available = verified | {"is_final": False}
    send = AsyncMock()
    monkeypatch.setattr(bot, "USE_DATABASE", True)
    monkeypatch.setattr(bot, "ADMIN_IDS", {81})
    monkeypatch.setattr(bot, "user_wallet", {23: 0.0})
    monkeypatch.setattr(bot, "credited_topups", {})
    monkeypatch.setattr(bot, "user_transactions", defaultdict(list))
    monkeypatch.setattr(bot, "all_transactions", [])
    monkeypatch.setattr(bot, "global_tx_id", 100)
    monkeypatch.setattr(bot, "CRYPTOMUS_PROCESSED", set())
    monkeypatch.setattr(bot, "CRYPTOMUS_PAYMENTS", {record["uuid"]: record})
    monkeypatch.setattr(bot, "schedule_admin_topup_credit_alert", lambda _: None)
    monkeypatch.setattr(bot, "app_instance", SimpleNamespace(bot=SimpleNamespace(send_message=send)))
    monkeypatch.setattr(bot, "get_cryptomus_status", lambda _: {"result": available})
    query = SimpleNamespace(message=SimpleNamespace(chat_id=81, reply_text=AsyncMock()))

    async def exercise():
        nonlocal available
        # The signed webhook's paid flag cannot replace the authenticated lookup.
        with pytest.raises(RuntimeError, match="could not be settled"):
            await bot.handle_cryptomus_webhook(verified)
        assert bot.user_wallet[23] == 0.0
        await bot.run_cryptomus_admin_recheck(query, 81, record["uuid"])
        assert "Verification Pending" in query.message.reply_text.await_args.args[0]
        available = verified
        if settlement_path == "callback":
            await bot.handle_cryptomus_webhook(verified)
        else:
            await asyncio.gather(*(bot.run_cryptomus_admin_recheck(query, 81, record["uuid"]) for _ in range(3)))
        await asyncio.gather(
            bot.handle_cryptomus_webhook(verified),
            bot.run_cryptomus_admin_recheck(query, 81, record["uuid"]),
            bot.run_cryptomus_admin_recheck(query, 81, record["uuid"]),
        )
        await bot.process_cryptomus_admin_alerts()

    asyncio.run(exercise())
    assert bot.user_wallet[23] == 11.85
    assert len(bot.all_transactions) == 1
    assert database.load_state()["user_wallet"]["23"] == 11.85
    admin_messages = [call.kwargs["text"] for call in send.await_args_list if call.kwargs.get("chat_id") == 81]
    assert len(admin_messages) == 2
    assert "Reported Paid:</b> 0.021085 BNB" in admin_messages[0]
    assert "CRYPTOMUS PAYMENT VERIFICATION PENDING" in admin_messages[0]
    assert "CRYPTOMUS PAYMENT CONFIRMED" in admin_messages[1]
    assert "<b>Amount Credited:</b> $11.85" in admin_messages[1]


def test_admin_recheck_rejects_non_admin_and_wrong_chat(monkeypatch):
    from unittest.mock import Mock

    lookup = Mock()
    monkeypatch.setattr(bot, "get_cryptomus_status", lookup)
    monkeypatch.setattr(bot, "ADMIN_IDS", {81})
    for user_id, chat_id in ((82, 82), (81, -100)):
        query = SimpleNamespace(message=SimpleNamespace(chat_id=chat_id, reply_text=AsyncMock()))
        asyncio.run(bot.run_cryptomus_admin_recheck(query, user_id, "fixture"))
        query.message.reply_text.assert_not_awaited()
    lookup.assert_not_called()


def test_invalid_webhook_signature_is_rejected_before_lookup(monkeypatch):
    import io
    import json
    from unittest.mock import Mock

    handler = object.__new__(bot.NowPaymentsWebhookHandler)
    raw = json.dumps({"uuid": "fixture", "status": "paid", "sign": "invalid"}).encode()
    handler.path = bot.CRYPTOMUS_WEBHOOK_PATH
    handler.headers = {"Content-Length": str(len(raw))}
    handler.rfile = io.BytesIO(raw)
    handler._send_json = Mock()
    route = AsyncMock()
    monkeypatch.setattr(bot, "CRYPTOMUS_PAYMENT_API_KEY", "synthetic-signing-key")
    monkeypatch.setattr(bot, "handle_cryptomus_webhook", route)
    handler.do_POST()
    assert handler._send_json.call_args.args[0] == 401
    route.assert_not_called()

@pytest.mark.parametrize(("change", "expected", "incident", "problem"), [
    ({"payment_status": "confirm_check", "is_final": False}, "pending", "verification_pending", None),
    ({"payment_amount": None}, "pending", "verification_pending", None),
    ({"payer_currency": "BNB"}, "rejected", "payment_mismatch", "amount"),
    ({"payment_amount": "7.00"}, "rejected", "payment_mismatch", "amount"),
    ({"order_id": "other-order"}, "rejected", "payment_mismatch", "identity_mismatch"),
    ({"payment_status": "fail"}, "rejected", "payment_failure", None),
])
def test_verification_alert_distinguishes_pending_and_rejected(shop, change, expected, incident, problem):
    record, verified = invoice()
    result = asyncio.run(bot.finalize_cryptomus_record(record, verified | change))
    assert result == {expected: True}
    assert not bot.all_orders
    call = bot.alert_cryptomus_review.await_args
    assert call.args[0] == incident
    assert call.kwargs.get("problem_kind") == problem
