"""Regression coverage using synthetic payments and a disposable PostgreSQL schema."""
import asyncio
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import os
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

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


def test_concurrent_webhook_verify_and_replays(shop, monkeypatch):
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
    assert bot.alert_cryptomus_review.await_count >= 2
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


def test_historical_ledger_blocks_replay_without_processed_marker(shop):
    record, verified = invoice()
    bot.all_transactions.append({
        "status": "Completed", "meta": {"provider": "Cryptomus", "payment_id": record["uuid"]},
    })
    assert bot.allocate_cryptomus_order(record, verified) == "duplicate"
    assert len(shop) == 2
    assert not bot.all_orders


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
    assert database.claim_cryptomus_delivery(second["uuid"])
    with database.get_conn() as conn:
        conn.execute("UPDATE cryptomus_order_deliveries SET next_attempt_at = NOW()")
    assert database.flag_interrupted_cryptomus_deliveries() == [second["uuid"]]
    assert database.flag_interrupted_cryptomus_deliveries() == []
    assert database.ready_cryptomus_deliveries() == []
    assert len(shop) == 0
