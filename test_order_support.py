"""Targeted order support regressions with synthetic customers and deliveries."""
import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

import bot
import order_support as support
from test_cryptomus_idempotency import pg  # noqa: F401 - disposable PostgreSQL fixture


@pytest.mark.parametrize(("description", "expected"), [
    ("Warranty: 10 hours", {"state": "fixed", "seconds": 36000, "start": "purchase"}),
    ("Bảo hành 24H", {"state": "fixed", "seconds": 86400, "start": "purchase"}),
    ("1-Day Warranty", {"state": "fixed", "seconds": 86400, "start": "purchase"}),
    ("Duration: 1 month | Warranty: 24 hours after delivery", {"state": "fixed", "seconds": 86400, "start": "delivery"}),
    ("Warranty: 24 hours đầu kể từ khi receive slot", {"state": "fixed", "seconds": 86400, "start": "delivery"}),
    ("No warranty", {"state": "none"}),
    ("Duration: 1 month", {"state": "review"}),
    ("Warranty: 10–24 hours", {"state": "review"}),
    ("Warranty: 24h after activation", {"state": "review"}),
    ("24h warranty\nWarranty: 3 days", {"state": "review"}),
])
def test_capture_warranty_only_for_clear_sale_terms(description, expected):
    assert support.warranty_snapshot({"details": description}) == expected


def test_immutable_warranty_uses_explicit_start_and_dhaka_boundary(monkeypatch):
    monkeypatch.setattr(bot, "get_user_language", lambda uid: "en")
    product = {"details": "Warranty: 10 hours after delivery"}
    order = {"user_id": 201, "status": "Completed"}
    bot.capture_order_support(order, product, paid=True)
    product["details"] = "Warranty: 1 hour"
    paid = datetime(2026, 12, 15, 16, 0, tzinfo=timezone.utc)
    delivered = paid + timedelta(minutes=30)
    cutoff = delivered + timedelta(hours=10)
    assert support.warranty_details(order, paid, delivered, cutoff)[0] == "Expired"
    assert support.warranty_details(order, paid, delivered, cutoff - timedelta(seconds=1))[0].startswith("Within time window")
    assert support.dhaka_time(cutoff) == "16 Dec 2026 · 08:30:00 AM"
    assert support.warranty_details(order, paid, None, cutoff)[1] is None
    assert support.warranty_details({"status": "Completed"}, paid, delivered, cutoff)[0].startswith("Manual review")


def test_lookup_separates_numeric_supplier_ref_and_does_not_infer_item_pairs():
    primary = {"id": 101, "user_id": 201, "external_order_id": "request-fixture"}
    separate = {"id": 102, "user_id": 201, "seller_order_code": "101", "seller_order_codes": ["101", "extra-fixture"]}
    failed = {"id": 103, "user_id": 201, "seller_order_code": "101"}
    jero = {"request-fixture": {"order_id": 101, "user_id": 999, "supplier_order_id": "unrelated-fixture"}}
    orders = [primary, separate, failed]
    assert support.find_matches(orders, jero, "#101") == [primary]
    assert support.find_matches(orders, jero, "supplier:101") == [separate, failed]
    assert support.find_matches(orders, jero, "request-fixture") == [primary]
    assert support.find_matches(orders, jero, "unrelated-fixture") == []
    assert support.find_matches(orders, jero, "extra") == []
    assert support.item_supplier_refs(separate, ["101", "extra-fixture"], 2) == ["", ""]
    separate["activation_results"] = [
        {"seller_order_code": "101", "delivered_count": 1},
        {"seller_order_code": "extra-fixture", "delivered_count": 1},
    ]
    assert support.item_supplier_refs(separate, ["101", "extra-fixture"], 2) == ["101", "extra-fixture"]


def test_private_admin_lookup_reveal_preserves_mask_and_chat_permissions(monkeypatch):
    order = {
        "id": 101, "user_id": 201, "status": "Completed", "product": "Fixture <Product>",
        "total": 5, "payment_type": "Wallet", "product_type": "api",
        "delivered_items": ["person@example.test | fixture<secret>"],
        "created_at": datetime(2026, 12, 15, 10, 0),
        "telegram_delivery_confirmed_at": datetime(2026, 12, 15, 10, 1),
        "seller_order_code": "vendor-id-fixture",
    }
    monkeypatch.setattr(bot, "all_orders", [order])
    monkeypatch.setattr(bot, "is_admin", lambda user_id: user_id == 99)
    message = SimpleNamespace(reply_text=AsyncMock())
    query = SimpleNamespace(answer=AsyncMock(), message=message)
    update = SimpleNamespace(callback_query=query, message=message, effective_user=SimpleNamespace(id=99),
                             effective_chat=SimpleNamespace(id=99, type="private"))
    context = SimpleNamespace(args=["#101"], user_data={})
    asyncio.run(bot.admin_order_lookup_command(update, context))
    summary = message.reply_text.await_args.args[0]
    assert "#101" in summary and "vendor-id-fixture" in summary
    assert "Fixture &lt;Product&gt;" in summary and "04:00:00 PM" in summary
    assert "p•••@e•••.test" in summary
    assert "fixture&lt;secret&gt;" not in summary and "person@example.test" not in summary
    assert message.reply_text.await_args.kwargs["protect_content"] is True

    for user_id, chat_id, chat_type in [(7, 7, "private"), (99, -1, "group")]:
        message.reply_text.reset_mock()
        update.effective_user.id = user_id
        update.effective_chat.id = chat_id
        update.effective_chat.type = chat_type
        asyncio.run(bot.handle_customer_admin(update, context, ["ops", "order_item", "101", "0"]))
        message.reply_text.assert_not_awaited()

    update.effective_user.id = update.effective_chat.id = 99
    update.effective_chat.type = "private"
    asyncio.run(bot.handle_customer_admin(update, context, ["ops", "order_item", "101", "0"]))
    revealed = message.reply_text.await_args
    assert "fixture&lt;secret&gt;" in revealed.args[0] and revealed.kwargs["protect_content"]


def test_failed_or_unconfirmed_delivery_does_not_reveal_stock():
    order = {"status": "Paid - Delivery Needs Review", "delivered_items": ["fixture"], "payment_type": "Wallet"}
    assert support.delivery_items(order, {}) == []
    order.update(status="Completed", payment_type="Cryptomus")
    assert support.delivery_items(order, {}) == []
    order["support_delivered_at"] = "2026-12-15T10:00:00+00:00"
    assert support.delivery_items(order, {}) == ["fixture"]


def test_pending_invite_can_show_recorded_destination_without_claiming_delivery():
    order = {
        "status": "Processing", "business_invite": True,
        "activation_emails": ["person@example.test", "other@example.test"],
        "activation_results": [{"email": "other@example.test", "order_code": "fixture-invite"}],
    }
    assert support.delivery_time(order, {}) is None
    assert support.delivery_items(order, {}) == order["activation_emails"]
    assert support.item_supplier_refs(order, ["fixture-invite"], 2) == ["", "fixture-invite"]



def test_cryptomus_delivery_timestamp_requires_exact_sent_order(pg):
    db = bot.db
    payment_id = "d6c09e8a-28df-48fe-bf22-dd320b08039f"
    with db.get_conn() as conn:
        conn.execute("""
            INSERT INTO cryptomus_order_deliveries
                (payment_uuid, invoice_order_id, order_id, allocation, delivery_state)
            VALUES (%s, 'fixture-invoice', 101, '{}'::jsonb, 'sending')
        """, (payment_id,))
    assert db.cryptomus_order_delivery_time(payment_id, 101) is None
    db.finish_cryptomus_delivery(payment_id, "sent")
    assert db.cryptomus_order_delivery_time(payment_id, 102) is None
    assert db.cryptomus_order_delivery_time(payment_id, 101).tzinfo is not None
