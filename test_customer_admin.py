import asyncio
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import bot
import customer_admin


def test_search_by_identity_and_linked_references():
    profiles = {23: {"first_name": "Jo Smith", "username": "new_name", "previous_usernames": ["original"]}}
    orders = [{"id": 3137, "user_id": 23}]
    invoices = [{"uuid": "invoice-A", "user_id": 23, "sender_address": "AbCd"}, {"uuid": "unlinked"}]
    for term in ("Jo Sm", "@new_", "@original", "23", "#3137", "invoice-a", "AbCd"):
        assert customer_admin.customer_ids(term, profiles, {23}, orders, [], invoices) == [23]
    for term in ("abcd", "unlinked", "unknown", "@"):
        assert customer_admin.customer_ids(term, profiles, {23}, orders, [], invoices) == []


def test_customer_wallet_action_sets_existing_amount_step_without_requesting_id(monkeypatch):
    monkeypatch.setattr(bot, "all_users", {23})
    monkeypatch.setattr(bot, "user_profiles", {})
    monkeypatch.setattr(bot, "admin_temp", {})
    monkeypatch.setattr(bot, "user_state", {})
    monkeypatch.setattr(bot, "user_mode", {})
    monkeypatch.setattr(bot, "is_admin", lambda uid: uid == 5)
    message = SimpleNamespace(reply_text=AsyncMock())
    query = SimpleNamespace(answer=AsyncMock(), message=message)
    update = SimpleNamespace(callback_query=query, effective_user=SimpleNamespace(id=5),
                             effective_chat=SimpleNamespace(id=5, type="private"))
    asyncio.run(bot.handle_customer_admin(update, SimpleNamespace(user_data={}), ["ops", "minus", "23"]))
    assert bot.admin_temp[5]["target_user_id"] == 23
    assert bot.admin_temp[5]["balance_action"] == "minus"
    assert bot.user_state[5]["step"] == "balance_amount_input"
    update.effective_chat.type = "group"
    asyncio.run(bot.handle_customer_admin(update, SimpleNamespace(user_data={}), ["ops", "add", "23"]))
    assert bot.admin_temp[5]["balance_action"] == "minus"

def test_failed_inventory_refresh_does_not_advertise_cached_positive_stock(monkeypatch):
    monkeypatch.setattr(bot, "get_seller_api_provider_status", lambda _: {
        "last_run_at": "2026-12-01T11:30:00", "last_success_at": "2026-12-01T11:29:00",
        "last_error": "temporary failure",
    })
    assert bot.displayed_supplier_stock({"last_stock": 9}) is None
    assert bot.displayed_supplier_stock({"last_stock": 0}) == 0

@pytest.fixture
def order_review(monkeypatch):
    order = {"id": 3174, "user_id": 23, "status": "pending_support", "product": "Fixture",
             "provider_id": "seller_2", "failure_category": "out_of_stock", "seller_order_code": "supplier-fixture",
             "payment_type": "Wallet", "total": 3.60, "delivery_review_required": True}
    monkeypatch.setattr(bot, "all_orders", [order])
    monkeypatch.setattr(bot, "all_users", {23})
    monkeypatch.setattr(bot, "user_profiles", {23: {"first_name": "Fixture Customer"}})
    monkeypatch.setattr(bot, "user_wallet", {23: 0})
    monkeypatch.setattr(bot, "user_transactions", {23: []})
    monkeypatch.setattr(bot, "jero_orders", {})
    monkeypatch.setattr(bot, "is_admin", lambda uid: uid == 5)
    monkeypatch.setattr(bot, "ensure_user", Mock())
    save = Mock()
    monkeypatch.setattr(bot, "save_bot_state_strict", save)
    message = SimpleNamespace(chat_id=5, reply_text=AsyncMock(), text="")
    user = SimpleNamespace(id=5)
    query = SimpleNamespace(answer=AsyncMock(), message=message, from_user=user)
    update = SimpleNamespace(effective_user=user, effective_chat=SimpleNamespace(id=5, type="private"),
                             message=message, callback_query=query)
    context = SimpleNamespace(user_data={}, bot=SimpleNamespace(send_message=AsyncMock()))

    async def click(data):
        query.data = data
        query.answer.reset_mock()
        await bot.handle_callback(update, context)
        query.answer.assert_awaited_once()
        return message.reply_text.await_args

    return SimpleNamespace(order=order, save=save, update=update, context=context, click=click, message=message)


def test_delivery_error_read_buttons_do_not_require_evidence(order_review):
    ui = order_review
    rows = bot.order_review_keyboard(ui.order).inline_keyboard
    assert [button.callback_data for row in rows for button in row] == [
        "ops:order:3174", "ops:profile:23", "ops:review:3174:any", "ops:review:3174:refund", "ops:review:3174:delivery"
    ]

    async def check():
        detail = (await ui.click(rows[0][0].callback_data)).args[0]
        assert all(piece in detail for piece in ("#3174", "Wallet", "out_of_stock", "supplier-fixture", "Needs review",
                                                  "None recorded"))
        profile = (await ui.click(rows[0][1].callback_data)).args[0]
        assert "Fixture Customer" in profile and "<code>23</code>" in profile

    asyncio.run(check())
    ui.save.assert_not_called()


@pytest.mark.parametrize(("action", "kind", "title", "label"), [
    ("any", "resolved", "CLOSE ORDER REVIEW", "✅ Confirm Resolved"),
    ("refund", "refund", "CONFIRM MANUAL REFUND", "✅ Yes, Refund Sent"),
    ("delivery", "delivery", "CONFIRM MANUAL DELIVERY", "✅ Yes, Account Sent"),
])
def test_delivery_error_resolution_routes_confirm_once_without_financial_effects(order_review, action, kind, title, label):
    ui = order_review
    original = ui.order.copy()

    async def check():
        confirmation = await ui.click(f"ops:review:3174:{action}")
        assert title in confirmation.args[0] and "#3174" in confirmation.args[0]
        if kind == "refund":
            assert "$3.60" in confirmation.args[0] and "Fixture Customer" in confirmation.args[0]
        if kind == "delivery":
            assert "Fixture Customer" in confirmation.args[0] and "<b>Product:</b> Fixture" in confirmation.args[0]
        buttons = confirmation.kwargs["reply_markup"].inline_keyboard[0]
        assert [button.text for button in buttons] == [label, "❌ Cancel"]
        ui.save.assert_not_called()
        callback = buttons[0].callback_data
        async def check_committed(*args, **kwargs):
            ui.save.assert_called_once()
            assert ui.order["admin_resolution"]["kind"] == "refund"
        ui.context.bot.send_message.side_effect = check_committed
        assert "Resolution recorded" in (await ui.click(callback)).args[0]
        assert "already used" in (await ui.click(callback)).args[0]
        assert "already closed" in (await ui.click("ops:review:3174:refund")).args[0]
        detail = (await ui.click("ops:order:3174")).args[0]
        assert "Refund reference: None recorded" in detail
        assert "Status: pending_support" in detail
        if kind != "resolved":
            assert "admin-reported manual" in detail

    asyncio.run(check())
    resolution = ui.order["admin_resolution"]
    assert resolution["kind"] == kind and resolution["source"] == "admin_attested"
    assert (resolution["order_id"], resolution["customer_id"], resolution["admin_id"]) == (3174, 23, 5)
    assert resolution["at"]
    if kind == "refund":
        assert resolution["amount"] == "3.60"
        ui.context.bot.send_message.assert_awaited_once()
        notice = ui.context.bot.send_message.await_args
        assert notice.args[0] == 23
        assert all(piece in notice.args[1] for piece in ("#3174", "$3.60", "Admin-confirmed manual refund"))
        assert "credited" not in notice.args[1]
    else:
        ui.context.bot.send_message.assert_not_awaited()
    assert {k: v for k, v in ui.order.items() if k != "admin_resolution"} == original
    assert bot.user_wallet == {23: 0}
    assert bot.user_transactions == {23: []}
    ui.save.assert_called_once()


def test_cancel_and_conflicting_confirmation_do_not_change_order(order_review):
    ui = order_review

    async def check():
        preview = await ui.click("ops:review:3174:refund")
        confirm, cancel = preview.kwargs["reply_markup"].inline_keyboard[0]
        await ui.click(cancel.callback_data)
        assert "expired" in (await ui.click(confirm.callback_data)).args[0]
        assert "admin_resolution" not in ui.order
        ui.context.bot.send_message.assert_not_awaited()
        delivery = await ui.click("ops:review:3174:delivery")
        delivery_confirm = delivery.kwargs["reply_markup"].inline_keyboard[0][0]
        assert "expired" in (await ui.click(confirm.callback_data)).args[0]
        await ui.click(delivery_confirm.callback_data)

    asyncio.run(check())
    ui.save.assert_called_once()
    assert ui.order["admin_resolution"]["kind"] == "delivery"


def test_concurrent_attestations_only_record_one_resolution(order_review):
    ui = order_review

    def attest(kind):
        return bot.resolve_reviewed_order(ui.order, 5, kind, customer_id=23, amount=Decimal("3.60"))

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(attest, ("refund", "delivery"))) == [False, True]
    ui.save.assert_called_once()


def test_attestation_rejects_unauthorized_changed_customer_and_amount(order_review):
    ui = order_review
    assert not bot.resolve_reviewed_order(ui.order, 6, "resolved", customer_id=23)
    assert not bot.resolve_reviewed_order(ui.order, 5, "resolved", customer_id=24)
    assert not bot.resolve_reviewed_order(ui.order, 5, "refund", customer_id=23, amount=Decimal("1.00"))
    ui.save.assert_not_called()


def test_recorded_manual_delivery_blocks_later_supplier_delivery(order_review):
    ui = order_review
    record = {"order_id": 3174, "state": "completed", "delivery_state": "ready", "delivery_sent": False}
    bot.jero_orders["fixture"] = record
    assert bot.resolve_reviewed_order(ui.order, 5, "delivery", customer_id=23)
    sender = SimpleNamespace(send_message=AsyncMock())
    assert not asyncio.run(bot.jero_deliver(sender, "fixture"))
    sender.send_message.assert_not_awaited()
    assert not record["delivery_sent"]
