"""Wallet regression tests against disposable PostgreSQL."""
import asyncio
from copy import deepcopy
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from telegram.error import Forbidden

import bot
import database
from test_cryptomus_idempotency import pg, shop  # noqa: F401 - shared PostgreSQL fixtures


@pytest.fixture
def wallet(shop, monkeypatch):
    monkeypatch.setattr(bot, "user_wallet", {23: 3.5999999999999996})
    monkeypatch.setattr(bot, "admin_temp", {})
    monkeypatch.setattr(bot, "api_purchase_in_progress", set())
    monkeypatch.setattr(bot, "update_user_profile", Mock())
    telegram = bot.app_instance.bot
    return SimpleNamespace(bot=telegram, application=SimpleNamespace(create_task=lambda task: task.close()))


def checkout(message_id):
    return SimpleNamespace(data="buy_qty_test_1",
                           message=SimpleNamespace(message_id=message_id, chat_id=23, reply_text=AsyncMock()))


def test_exact_cent_checkout_reserves_before_telegram_and_blocks_concurrent_debits(wallet, monkeypatch):
    started = asyncio.Event()
    release = asyncio.Event()

    async def deliver(*args):
        started.set()
        await release.wait()

    sender = AsyncMock(side_effect=deliver)
    monkeypatch.setattr(bot, "send_allocated_accounts", sender)

    async def exercise():
        purchase = asyncio.create_task(bot.process_wallet_purchase(checkout(8), wallet, 23, "test", 1, 3.60))
        await asyncio.wait_for(started.wait(), timeout=5)
        try:
            assert bot.wallet_balance_usd(23) == Decimal("0.00")
            assert await bot.process_wallet_purchase(checkout(8), wallet, 23, "test", 1, 3.60) is False
            assert await bot.process_wallet_purchase(checkout(9), wallet, 23, "test", 1, 3.60) is False
        finally:
            release.set()
        assert await purchase is True

    asyncio.run(exercise())
    sender.assert_awaited_once()
    saved = database.load_state()
    assert saved["user_wallet"]["23"] == 0
    assert len(saved["all_orders"]) == len(saved["all_transactions"]) == 1
    assert len(saved["PRODUCTS"]["test"]["accounts"]) == 1


def test_repeated_request_with_spendable_balance_cannot_buy_again(wallet):
    bot.user_wallet[23] = 10.0
    assert asyncio.run(bot.process_wallet_purchase(checkout(8), wallet, 23, "test", 1, 3.60))
    assert asyncio.run(bot.process_wallet_purchase(checkout(8), wallet, 23, "test", 1, 3.60)) is False
    assert bot.wallet_balance_usd(23) == Decimal("6.40")
    assert len(bot.all_orders) == len(bot.all_transactions) == 1


def test_one_cent_short_is_rejected_without_deducting(wallet):
    bot.user_wallet[23] = 3.59
    assert asyncio.run(bot.process_wallet_purchase(checkout(8), wallet, 23, "test", 1, 3.60)) is False
    assert bot.wallet_balance_usd(23) == Decimal("3.59")
    assert not bot.all_orders and not bot.all_transactions
    assert len(bot.PRODUCTS["test"]["accounts"]) == 2


def test_stale_database_revision_rolls_back_wallet_order_stock_and_claim(wallet, monkeypatch):
    database.save_state(bot._json_safe(bot.build_state_snapshot()))
    monkeypatch.setattr(database, "_state_revision", 0)
    assert asyncio.run(bot.process_wallet_purchase(checkout(8), wallet, 23, "test", 1, 3.60)) is False
    assert bot.user_wallet[23] == 3.5999999999999996
    assert not bot.all_orders and not bot.all_transactions
    assert len(bot.PRODUCTS["test"]["accounts"]) == 2
    wallet.bot.send_message.assert_not_awaited()
    with database.get_conn() as conn:
        assert conn.execute("SELECT count(*) FROM wallet_operations").fetchone() == (0,)


def test_replacement_worker_waits_and_reloads_after_purchase(pg):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    waiting = Event()

    def replacement():
        waiting.set()
        with database.bot_process_slot(wait_seconds=5):
            return database.load_state()

    with ThreadPoolExecutor(max_workers=1) as workers:
        with database.bot_process_slot():
            with pytest.raises(RuntimeError, match="still owns the PostgreSQL worker lock"):
                with database.bot_process_slot(wait_seconds=0):
                    pytest.fail("A competing worker entered the live writer slot")
            successor = workers.submit(replacement)
            assert waiting.wait(2)
            assert database.save_wallet_operation("worker-handoff-checkout", {"purchase_count": 1})
            assert not successor.done()
        assert successor.result(timeout=6) == {"purchase_count": 1}
        with database.bot_process_slot():
            assert not database.save_wallet_operation("worker-handoff-checkout", {"purchase_count": 2})
            assert database.load_state() == {"purchase_count": 1}


def test_admin_balance_confirmation_is_exact_authorized_and_single_use(wallet):
    admin = next(iter(bot.ADMIN_IDS))
    bot.admin_temp[admin] = {
        "balance_action": "minus", "target_user_id": 23, "balance_amount": "3.60", "balance_nonce": "once",
    }
    assert not bot.apply_admin_balance_adjustment(admin, "stale")[0]
    assert bot.apply_admin_balance_adjustment(admin, "once")[0]
    assert not bot.apply_admin_balance_adjustment(admin, "once")[0]
    assert bot.wallet_balance_usd(23) == Decimal("0.00")
    assert database.load_state()["all_transactions"][0]["amount"] == -3.60
    bot.admin_temp[admin]["balance_nonce"] = "too-much"
    assert not bot.apply_admin_balance_adjustment(admin, "too-much")[0]
    assert len(bot.all_transactions) == 1


@pytest.mark.parametrize("mode", ["completed", "ambiguous", "not_sent"])
def test_mapped_checkout_reserves_before_supplier_and_never_replays(wallet, monkeypatch, mode):
    mapping = {"api_product_id": "E11", "provider_id": "seller_2", "name": "ElevenLabs",
               "selling_price": 3.60, "last_stock": 5}
    monkeypatch.setattr(bot, "find_api_shop_mapping", lambda token: mapping)
    monkeypatch.setattr(bot, "get_seller_api_provider", lambda provider: {"enabled": True, "configured": True})
    monkeypatch.setattr(bot, "validate_api_shop_purchase", lambda *args: None)
    monkeypatch.setattr(bot, "api_mapping_requires_customer_email", lambda mapping: False)

    def supplier(*args):
        assert bot.wallet_balance_usd(23) == Decimal("0.00")
        with database.get_conn() as conn:
            reserved, = conn.execute("SELECT value->'user_wallet'->>'23' FROM bot_state WHERE key='main'").fetchone()
        assert Decimal(reserved) == 0
        if mode != "completed":
            category = "timeout" if mode == "ambiguous" else "not_sent"
            raise bot.BuyerAPIError("synthetic supplier failure", category)
        return {"accounts": ["synthetic|account"], "order_code": "test-supplier", "remaining_stock": 4}

    post = Mock(side_effect=supplier)
    monkeypatch.setattr(bot, "purchase_buyer_api_product", post)
    purchase = lambda: bot.process_api_shop_purchase(wallet, 23, "test-token", 1, request_key="checkout-8")
    assert asyncio.run(purchase()) is (mode == "completed")
    customer_notice = wallet.bot.send_message.await_args
    assert asyncio.run(purchase()) is False
    post.assert_called_once()
    saved = database.load_state()
    assert bot.wallet_balance_usd(23) == Decimal("0.00")
    assert len(saved["all_orders"]) == len(saved["all_transactions"]) == 1
    assert saved["all_orders"][0]["status"] == ("Completed" if mode == "completed" else "pending_support")
    if mode != "completed":
        assert "Order Delivery Failed" in customer_notice.args[1]
        assert customer_notice.kwargs["reply_markup"].inline_keyboard[0][0].url == bot.SUPPORT_URL


def test_wallet_cent_arithmetic_reconstructs_legacy_float_and_exact_total(wallet, monkeypatch):
    assert bot.wallet_usd(0.1 + 0.2) == Decimal("0.30")
    assert bot.wallet_usd("3.59") < bot.wallet_usd(3.5999999999999996)
    monkeypatch.setattr(bot, "get_effective_unit_price", lambda *args: 1.2)
    _, total = bot.calculate_order_total("test", 3, 23)
    assert bot.wallet_usd(total) == Decimal("3.60")

@pytest.mark.parametrize("old_status", ["Failed", "pending_support", "Pending", "Processing", "Delivery Error"])
def test_independent_checkout_preserves_old_order_and_cannot_replay(wallet, monkeypatch, old_status):
    old_order = {"id": 3137, "user_id": 23, "status": old_status, "product_type": "api",
                 "api_product_id": "E11", "provider_id": "seller_2"}
    monkeypatch.setattr(bot, "all_orders", [old_order])
    monkeypatch.setattr(bot, "find_api_shop_mapping", lambda _: {
        "api_product_id": "E11", "provider_id": "seller_2", "name": "Fixture", "selling_price": 3.60,
    })
    monkeypatch.setattr(bot, "get_seller_api_provider", lambda _: {"enabled": True, "configured": True})
    monkeypatch.setattr(bot, "validate_api_shop_purchase", lambda *args: None)
    post = Mock(return_value={"accounts": ["synthetic|account"], "order_code": "test-supplier"})
    monkeypatch.setattr(bot, "purchase_buyer_api_product", post)

    if old_status != "Failed":
        monkeypatch.setattr(bot, "user_wallet", {23: 7.20})
    if old_status == "Failed":
        monkeypatch.setattr(bot, "user_wallet", {23: 0})
        monkeypatch.setattr(bot, "user_mode", {23: "client"})
        monkeypatch.setattr(bot, "user_state", {23: {"step": "awaiting_promo"}})
        monkeypatch.setattr(bot, "used_promo_codes", {23: set()})
        monkeypatch.setattr(bot, "PROMO_CODES", {"FIXTURE": {"amount": 3.60, "enabled": True, "one_time": True}})
        monkeypatch.setattr(bot, "send_client_main_text", AsyncMock())
        update = SimpleNamespace(effective_user=SimpleNamespace(id=23),
                                 message=SimpleNamespace(text="fixture", chat_id=23))
        asyncio.run(bot.handle_text(update, wallet))
        assert bot.wallet_balance_usd(23) == Decimal("3.60")
        assert "FIXTURE" not in bot.PROMO_CODES

    purchase = lambda: bot.process_api_shop_purchase(wallet, 23, "new", 1, request_key="new-confirmation")
    assert asyncio.run(purchase()) is True
    assert asyncio.run(purchase()) is False
    assert bot.wallet_balance_usd(23) == Decimal("0.00" if old_status == "Failed" else "3.60")
    post.assert_called_once()
    saved = database.load_state()["all_orders"]
    assert saved[0] == old_order
    assert len(saved) == 2 and saved[1]["id"] != 3137

def test_local_delivery_failure_stays_paid_for_review(wallet, monkeypatch):
    sender = AsyncMock(side_effect=RuntimeError("Telegram outcome unknown"))
    monkeypatch.setattr(bot, "send_allocated_accounts", sender)
    bot.user_wallet[23] = 7.20
    assert asyncio.run(bot.process_wallet_purchase(checkout(80), wallet, 23, "test", 1, 3.60))
    assert not asyncio.run(bot.process_wallet_purchase(checkout(80), wallet, 23, "test", 1, 3.60))
    sender.assert_awaited_once()
    state = database.load_state()
    assert state["user_wallet"]["23"] == 3.60
    assert state["all_orders"][0]["status"] == "Paid - Delivery Needs Review"
    assert len(state["all_transactions"]) == 1
    assert "Order Delivery Failed" in wallet.bot.send_message.await_args.args[1]
    order = state["all_orders"][0]
    rendered = bot.render_user_order_details(23, order["id"])
    assert all(item not in rendered for item in order["delivered_items"])


@pytest.mark.parametrize(("action", "notice", "amount_text", "balance"), [
    ("add", "WALLET BALANCE ADDED", "Amount credited:</b> $1.25", "4.85"),
    ("minus", "WALLET BALANCE ADJUSTED", "Amount deducted:</b> $1.25", "2.35"),
])
def test_admin_balance_notice_uses_committed_values_once(wallet, monkeypatch, action, notice, amount_text, balance):
    admin = next(iter(bot.ADMIN_IDS))
    bot.admin_temp[admin] = {"balance_action": action, "target_user_id": 23, "balance_amount": "1.25",
                            "balance_nonce": "once", "balance_reason": "internal-admin-note"}
    monkeypatch.setattr(bot, "user_profiles", {23: {"first_name": "Fixture <Customer>", "username": "shop_fixture"}})
    query = SimpleNamespace(data="balance_confirm_update:once", message=SimpleNamespace(reply_text=AsyncMock()),
                            from_user=SimpleNamespace(id=admin, first_name="Fixture Admin", username="shop_admin"),
                            answer=AsyncMock())

    async def committed_send(user_id, text, **_):
        assert user_id == 23
        assert database.load_state()["user_wallet"]["23"] == float(balance)
        assert notice in text and amount_text in text and "$3.60" in text and f"${balance}" in text
        assert "internal-admin-note" not in text

    wallet.bot.send_message.side_effect = committed_send

    async def exercise():
        query.data = "balance_confirm_update:stale"
        await bot.handle_callback(SimpleNamespace(callback_query=query), wallet)
        wallet.bot.send_message.assert_not_awaited()
        query.data = "balance_confirm_update:once"
        await bot.handle_callback(SimpleNamespace(callback_query=query), wallet)
        confirmation = query.message.reply_text.await_args
        text = confirmation.args[0]
        transaction = bot.all_transactions[0]
        assert all(field in text for field in (
            "Fixture &lt;Customer&gt;", "@shop_fixture", "<code>23</code>", "Fixture Admin", "@shop_admin",
            "Add Balance" if action == "add" else "Minus Balance", "$1.25", "$3.60",
            f"${balance}", "internal-admin-note", bot.format_dt(transaction["created_at"]),
            f"#{transaction['id']}", "Telegram Accepted",
        ))
        assert "Customer Received" not in text
        buttons = confirmation.kwargs["reply_markup"].inline_keyboard[0]
        assert [button.callback_data for button in buttons] == ["ops:profile:23", "ops:ledger:0:23"]
        await bot.handle_callback(SimpleNamespace(callback_query=query), wallet)

    asyncio.run(exercise())
    wallet.bot.send_message.assert_awaited_once()
    assert len(database.load_state()["all_transactions"]) == 1


@pytest.mark.parametrize(("error", "status", "detail"), [
    (RuntimeError("sensitive provider error"), "Unconfirmed", "RuntimeError"),
    (Forbidden("bot was blocked by the user <fixture>"), "Failed", "bot was blocked by the user &lt;fixture&gt;"),
])
def test_failed_customer_notice_does_not_reverse_committed_adjustment(wallet, capsys, error, status, detail):
    admin = next(iter(bot.ADMIN_IDS))
    bot.admin_temp[admin] = {"balance_action": "add", "target_user_id": 23, "balance_amount": "1.25",
                            "balance_nonce": "once"}
    wallet.bot.send_message.side_effect = error
    query = SimpleNamespace(data="balance_confirm_update:once", message=SimpleNamespace(reply_text=AsyncMock()),
                            from_user=SimpleNamespace(id=admin), answer=AsyncMock())
    asyncio.run(bot.handle_callback(SimpleNamespace(callback_query=query), wallet))
    assert database.load_state()["user_wallet"]["23"] == 4.85
    output = capsys.readouterr().out
    assert "Customer financial notice failed" in output and type(error).__name__ in output
    assert "sensitive provider error" not in output
    reply = query.message.reply_text.await_args.args[0]
    assert "WALLET ADJUSTMENT SAVED" in reply and f"Customer notification:</b> {status}" in reply
    assert detail in reply
    asyncio.run(bot.handle_callback(SimpleNamespace(callback_query=query), wallet))
    wallet.bot.send_message.assert_awaited_once()
    assert database.load_state()["user_wallet"]["23"] == 4.85

def test_seller_one_buyer_email_setting_and_checkout(wallet, monkeypatch):
    admin = next(iter(bot.ADMIN_IDS))
    provider_id = "default"
    product_id = "fixture-chatgpt-business"
    mapping = {"api_product_id": product_id, "provider_id": provider_id, "name": "ChatGPT Business",
               "selling_price": 3.60, "last_stock": 5, "enabled": True}
    key = bot.seller_api_mapping_key(product_id, provider_id)
    token = bot.api_shop_callback_token(product_id, provider_id)
    monkeypatch.setattr(bot, "api_product_mappings", {key: mapping})
    monkeypatch.setattr(bot, "admin_temp", {admin: {"selected_api_mapping_key": key}})
    monkeypatch.setattr(bot, "user_state", {23: {"step": "main"}})
    monkeypatch.setattr(bot, "user_mode", {23: "client"})
    monkeypatch.setattr(bot, "ensure_user", Mock())
    monkeypatch.setattr(bot, "edit_seller_api_callback_message", AsyncMock())
    monkeypatch.setattr(bot, "send_shop_inline_with_style_fallback", AsyncMock())
    monkeypatch.setattr(bot, "find_api_shop_mapping", lambda candidate: mapping if candidate == token else None)
    monkeypatch.setattr(bot, "validate_api_shop_purchase", lambda *args: None)
    provider = {"enabled": True, "configured": True, "type": "fixture", "api_key": "mock-key"}
    monkeypatch.setattr(bot, "get_seller_api_provider", lambda _: provider)
    monkeypatch.setattr(bot, "_validate_buyer_api_config", lambda _: provider)
    monkeypatch.setattr(bot, "buyer_api_endpoint", lambda *args: "https://supplier.invalid/purchase")
    post = Mock(return_value=Mock(ok=True, json=lambda: {
        "success": True, "data": {"accounts": ["synthetic delivery"], "order_code": "synthetic"},
    }))
    monkeypatch.setattr(bot.requests, "post", post)

    def tap(user_id, data):
        query = SimpleNamespace(data=data, from_user=SimpleNamespace(id=user_id), answer=AsyncMock(),
                                message=SimpleNamespace(chat_id=user_id, message_id=10, reply_text=AsyncMock()))
        asyncio.run(bot.handle_callback(SimpleNamespace(callback_query=query), wallet))
        return query

    buttons = bot.api_shop_mapping_manager_keyboard(mapping).inline_keyboard
    labels = [row[0].text for row in buttons]
    i = labels.index("📝 Edit Product Details")
    assert labels[i + 1] == "📩 Buyer Input: No Input"
    menu = buttons[i + 1][0].callback_data
    tap(admin, menu)
    options = bot.edit_seller_api_callback_message.await_args.args[3].inline_keyboard
    assert [row[0].text for row in options[:2]] == ["✅ No Input", "Email"]
    tap(admin, options[1][0].callback_data)
    assert mapping["buyer_input"] == "email"
    assert "📩 Buyer Input: Email" in [
        row[0].text for row in bot.edit_seller_api_callback_message.await_args.args[3].inline_keyboard
    ]
    bot.sync_api_product_mapping_validity([{"id": product_id, "name": "ChatGPT Business", "stock": 4}])
    assert mapping["buyer_input"] == "email"
    tap(23, f"api_shop_buy_{token}")
    assert bot.user_state[23]["step"] == "api_shop_customer_email"
    assert "Please enter your email" in wallet.bot.send_message.await_args.args[1]
    reply = SimpleNamespace(text="buyer@example.com", chat_id=23, message_id=11, reply_text=AsyncMock())
    asyncio.run(bot.handle_text(SimpleNamespace(effective_user=SimpleNamespace(id=23), message=reply), wallet))
    post.assert_not_called()
    confirm = reply.reply_text.await_args.kwargs["reply_markup"].inline_keyboard[0][0].callback_data
    tap(23, confirm)
    tap(23, confirm)
    post.assert_called_once()
    assert post.call_args.kwargs["json"] == {
        "key": "mock-key", "product_id": product_id, "quantity": 1, "lang": "en",
        "customer_email": "buyer@example.com",
    }

    mapping["requires_customer_email"] = True
    blocked = tap(admin, menu + ":none")
    assert blocked.answer.await_args.kwargs["show_alert"]
    assert mapping["buyer_input"] == "email"
    assert bot.api_mapping_requires_customer_email({"requires_customer_email": True, "buyer_input": "none"})


def test_admin_business_invite_checkout_and_notification_once(wallet, monkeypatch):
    user = 23
    admin = next(iter(bot.ADMIN_IDS))
    target = bot.SELLER_ONE_BUSINESS_SLOT_ID
    mapping = {"api_product_id": target, "provider_id": "default", "name": "ChatGPT Business Slot · 1 Month",
               "selling_price": 4, "last_stock": 0, "enabled": True,
               "category_id": bot.DEFAULT_CATEGORY_ID, "requires_customer_email": True,
               "business_invite_capacity": "unlimited"}
    monkeypatch.setattr(bot, "api_product_mappings", {target: mapping})
    monkeypatch.setattr(bot, "user_wallet", {user: 10.0})
    monkeypatch.setattr(bot, "user_state", {user: {"step": "main"}})
    monkeypatch.setattr(bot, "user_mode", {user: "client"})
    monkeypatch.setattr(bot, "ensure_user", Mock())
    monkeypatch.setattr(bot, "send_shop_inline_with_style_fallback", AsyncMock())
    monkeypatch.setattr(bot, "purchase_buyer_api_product", Mock(side_effect=AssertionError("supplier purchase")))
    monkeypatch.setattr(bot, "get_seller_api_provider", Mock(return_value={"enabled": False, "configured": False}))
    monkeypatch.setenv("SELLER_ONE_BUSINESS_ACTIVATION_PAUSED", "1")
    bot.sync_api_product_mapping_validity([], provider_id="default")
    assert bot.is_api_shop_mapping_visible(mapping)
    assert "📦 ∞" in bot.api_shop_product_row(mapping)[0][0].text
    details = bot.render_api_shop_product_details(mapping)
    assert "<b>Delivery:</b> Workspace invite by email." in details
    assert "Instant delivery" not in details
    assert bot.seller_api_resolve_product(bot.seller_api_public_mapped_product_id(mapping)) == (None, None, None)
    assert bot.seller_api_product_item("api", target, mapping, "en") is None

    def tap(user_id, data):
        q = SimpleNamespace(data=data, from_user=SimpleNamespace(id=user_id), answer=AsyncMock(),
                            message=SimpleNamespace(chat_id=user_id, message_id=10, reply_text=AsyncMock()))
        asyncio.run(bot.handle_callback(SimpleNamespace(callback_query=q), wallet))

    token = bot.api_shop_callback_token(target)
    tap(user, f"api_shop_buy_{token}")
    assert bot.user_state[user]["step"] == "api_shop_customer_email"
    reply = SimpleNamespace(text="buyer@example.com", chat_id=user, message_id=11, reply_text=AsyncMock())
    asyncio.run(bot.handle_text(SimpleNamespace(effective_user=SimpleNamespace(id=user), message=reply), wallet))
    draft = reply.reply_text.await_args
    assert "buyer@example.com" in draft.args[0] and "$4.00" in draft.args[0]
    key = draft.kwargs["reply_markup"].inline_keyboard[0][0].callback_data
    tap(user, key)
    tap(user, key)
    bot.purchase_buyer_api_product.assert_not_called()
    assert bot.wallet_balance_usd(user) == Decimal("6.00")
    saved = database.load_state()
    order, = saved["all_orders"]
    assert order["status"] == "Processing"
    assert len(saved["all_transactions"]) == 1
    alerts = [c for c in wallet.bot.send_message.await_args_list if "Mark Invite Sent" in str(c)]
    assert len(alerts) == len(bot.ADMIN_IDS)
    assert all("buyer@example.com" in str(c) and "Quantity: 1" in str(c) for c in alerts)
    assert any("Your order is processing." in str(c) for c in wallet.bot.send_message.await_args_list)
    button = f"business_invite_sent:{order['id']}"
    tap(user, button)
    assert database.load_state()["all_orders"][0]["status"] == "Processing"
    tap(admin, button)
    tap(admin, button)
    assert database.load_state()["all_orders"][0]["status"] == "Invite Sent"
    assert sum("Please check your inbox." in str(c) for c in wallet.bot.send_message.await_args_list) == 1


def test_warzone_timeout_then_restart_recovers_same_saved_item(wallet, monkeypatch):
    from telegram.error import TimedOut

    mapping = {"api_product_id": "S_15", "provider_id": "seller_2", "name": "Fixture",
               "selling_price": 3.60, "last_stock": 5}
    monkeypatch.setattr(bot, "find_api_shop_mapping", lambda _: mapping)
    monkeypatch.setattr(bot, "get_seller_api_provider", lambda _: {"enabled": True, "configured": True})
    monkeypatch.setattr(bot, "validate_api_shop_purchase", lambda *args: None)
    monkeypatch.setattr(bot, "notify_admin_api_purchase_failure", AsyncMock())
    monkeypatch.setattr(bot, "ensure_user", Mock())
    supplier = Mock(return_value={"accounts": ["fixture|<saved>"], "order_code": "ORD-FIXTURE"})

    async def telegram_send(*args, **kwargs):
        if "fixture|&lt;saved&gt;" in kwargs.get("text", ""):
            saved_order, = database.load_state()["all_orders"]
            assert saved_order["seller_order_code"] == "ORD-FIXTURE"
            assert saved_order["delivered_items"] == ["fixture|<saved>"]
            raise TimedOut()
        return SimpleNamespace(message_id=10)

    monkeypatch.setattr(bot, "purchase_buyer_api_product", supplier)
    wallet.bot.send_message.side_effect = telegram_send
    args = (wallet, 23, "test-token", 1)
    assert not asyncio.run(bot.process_api_shop_purchase(*args, request_key="timeout-1"))
    saved = database.load_state()
    order, = saved["all_orders"]
    assert order["status"] == "Paid - Delivery Needs Review"
    assert "telegram_delivery_message_ids" not in order
    assert len(saved["all_transactions"]) == 1
    # Rehydrate the separate buyer/order lists as a new process would.
    monkeypatch.setattr(bot, "all_orders", deepcopy(saved["all_orders"]))
    monkeypatch.setattr(bot, "user_orders", {23: deepcopy(saved["user_orders"]["23"])})
    assert "fixture|" not in bot.render_user_order_details(23, order["id"])
    button = bot.user_order_details_keyboard(0, 23, order).inline_keyboard[0][0].callback_data

    def tap(buyer, chat_type):
        q = SimpleNamespace(data=button, from_user=SimpleNamespace(id=buyer), answer=AsyncMock(),
                            message=SimpleNamespace(chat=SimpleNamespace(id=buyer, type=chat_type)),
                            edit_message_text=AsyncMock())
        asyncio.run(bot.handle_callback(SimpleNamespace(callback_query=q), wallet))
        return q

    tap(24, "private").edit_message_text.assert_not_called()
    tap(23, "group").edit_message_text.assert_not_called()
    rendered = tap(23, "private")
    assert "fixture|&lt;saved&gt;" in rendered.edit_message_text.await_args.kwargs["text"]
    viewed = database.load_state()["all_orders"][0]["account_details_viewed_at"]
    tap(23, "private")
    assert database.load_state()["all_orders"][0]["account_details_viewed_at"] == viewed
    assert not asyncio.run(bot.process_api_shop_purchase(*args, request_key="timeout-1"))
    supplier.assert_called_once()
    assert sum("fixture|" in c.kwargs.get("text", "") for c in wallet.bot.send_message.await_args_list) == 1
    assert len(database.load_state()["all_transactions"]) == 1
    assert bot.wallet_balance_usd(23) == Decimal("0.00")


def test_warzone_rate_limit_honors_retry_after_and_keeps_message_id(monkeypatch, capsys):
    from telegram.error import RetryAfter

    sleep = AsyncMock()
    monkeypatch.setattr(bot.asyncio, "sleep", sleep)
    send = AsyncMock(side_effect=[RetryAfter(6), SimpleNamespace(message_id=42)])
    order = {"id": 3344, "user_id": 23}
    asyncio.run(bot.send_warzone_delivery(SimpleNamespace(send_message=send), order, ["private credential"]))
    sleep.assert_awaited_once_with(6)
    assert send.await_count == 2
    assert order["telegram_delivery_message_ids"] == [42]
    logs = capsys.readouterr().out
    assert "3344" in logs and "attempt=1" in logs and "RetryAfter" in logs
    assert "private credential" not in logs


@pytest.mark.parametrize("outcome", ["accepted", "rejected", "timeout"])
def test_business_api_checkout_is_durable_and_never_repeats(wallet, monkeypatch, outcome):
    import requests

    uid = 23
    email = "workspace@example.com"
    target = bot.SELLER_ONE_BUSINESS_SLOT_ID
    mapping = {"api_product_id": target, "provider_id": "default", "name": "ChatGPT Business",
               "selling_price": 4, "enabled": True, "last_stock": 3, "requires_customer_email": True,
               "category_id": bot.DEFAULT_CATEGORY_ID, "business_invite_capacity": "unlimited"}
    monkeypatch.setenv("SELLER_ONE_BUSINESS_API_ENABLED", "1")
    monkeypatch.setattr(bot, "api_product_mappings", {target: mapping})
    monkeypatch.setattr(bot, "user_wallet", {uid: 10.0})
    monkeypatch.setattr(bot, "notify_admin_api_purchase_failure", AsyncMock())
    provider = {"type": "telegram_buyer", "api_key": "mock-key"}
    monkeypatch.setattr(bot, "_validate_buyer_api_config", lambda _: provider)
    monkeypatch.setattr(bot, "buyer_api_endpoint", lambda *args: "https://supplier.invalid/purchase")

    def upstream(url, *, json, **options):
        assert json["product_id"] == bot.SELLER_ONE_BUSINESS_API_ID
        assert json["customer_email"] == email and json["quantity"] == 1
        assert options["allow_redirects"] is False
        saved = database.load_state()
        assert len(saved["all_transactions"]) == 1
        assert saved["all_orders"][0]["status"] == "pending_support"
        assert saved["all_orders"][0]["supplier_product_id"] == bot.SELLER_ONE_BUSINESS_API_ID
        assert json["webhook_url"].startswith(bot.PUBLIC_SITE_URL + bot.business_slot_delivery.PATH_PREFIX)
        assert len(saved["all_orders"][0]["business_slot_attempts"]) == 1
        assert json["webhook_url"].rsplit("/", 1)[1] not in repr(saved["all_orders"][0])
        if outcome == "timeout":
            raise requests.ReadTimeout()
        data = ({"success": True, "orderCode": "API_ORDER_TEST", "status": "pending_approval"}
                if outcome == "accepted" else {"success": False, "message": "product unavailable"})
        return Mock(status_code=200, ok=True, json=lambda: data)

    post = Mock(side_effect=upstream)
    monkeypatch.setattr(bot.requests, "post", post)
    state = {"qty": 1, "customer_emails": [email], "business_invite_total": "4.00", "nonce": "one"}
    asyncio.run(bot.confirm_admin_business_invite(wallet, uid, mapping, state))
    saved = database.load_state()
    monkeypatch.setattr(bot, "all_orders", deepcopy(saved["all_orders"]))
    monkeypatch.setattr(bot, "all_transactions", deepcopy(saved["all_transactions"]))
    monkeypatch.setattr(bot, "user_transactions", {uid: deepcopy(saved["user_transactions"][str(uid)])})
    asyncio.run(bot.confirm_admin_business_invite(wallet, uid, mapping, state))
    post.assert_called_once()
    assert bot.wallet_balance_usd(uid) == Decimal("6.00")
    order, = saved["all_orders"]
    if outcome == "accepted":
        assert order["status"] == "Processing" and order["seller_order_code"] == "API_ORDER_TEST"
        expected = ("✅ Order confirmed!\nWe aim to send your ChatGPT Business workspace invite to "
                    f"{email} within 1–3 hours. Please check your inbox and spam folder.")
        assert sum(c.args == (uid, expected) for c in wallet.bot.send_message.await_args_list) == 1
        for admin_id in bot.ADMIN_IDS:
            receipts = [c.args[1] for c in wallet.bot.send_message.await_args_list if c.args[0] == admin_id
                        and "BUSINESS SLOT ORDER" in c.args[1]]
            assert len(receipts) == 1
            assert f"Shop order: #{order['id']}" in receipts[0]
            assert f"Activation email: {email}" in receipts[0]
            assert "Seller 1 order: #API_ORDER_TEST" in receipts[0]
    else:
        assert order["status"] == "pending_support" and order["delivery_review_required"]
        assert not order.get("seller_order_code")
        bot.notify_admin_api_purchase_failure.assert_not_awaited()
        for admin_id in bot.ADMIN_IDS:
            receipts = [c.args[1] for c in wallet.bot.send_message.await_args_list if c.args[0] == admin_id
                        and "BUSINESS SLOT ORDER" in c.args[1]]
            assert len(receipts) == 1
            assert f"Shop order: #{order['id']}" in receipts[0]
            assert f"Activation email: {email}" in receipts[0]
            assert "Seller 1 order: Not returned yet" in receipts[0]
        assert any("do not reorder" in c.args[1] for c in wallet.bot.send_message.await_args_list if c.args[0] == uid)

    # Simulate the documented supplier completion after customer checkout and reload.
    token = post.call_args.kwargs["json"]["webhook_url"].rsplit("/", 1)[1]
    completion = {"success": True, "event": "order_completed", "orderCode": "API_ORDER_TEST",
                  "email": email, "status": "completed"}
    assert bot.business_slot_delivery.apply_webhook(bot, token, completion)[0] == 200
    assert bot.business_slot_delivery.apply_webhook(bot, token, completion)[0] == 200
    persisted = database.load_state()
    assert persisted["all_orders"][0]["status"] == "Invite Sent"
    assert persisted["all_transactions"][0]["meta"]["fulfillment_status"] == "completed"
    assert persisted["user_wallet"][str(uid)] == 6.0
    asyncio.run(bot.business_slot_delivery.send_completion(bot, wallet.bot, bot.all_orders[0]))
    asyncio.run(bot.business_slot_delivery.send_completion(bot, wallet.bot, bot.all_orders[0]))
    assert sum("Order Completed!" in c.args[1] for c in wallet.bot.send_message.await_args_list if c.args[0] == uid) == 1


@pytest.mark.parametrize(("sku_prefix", "supplier_status", "expected_status"), [
    ("", "completed", "Invite Sent"),
    ("w1_", "", "Processing"),
    ("w1_", "pending_approval", "Processing"),
])
def test_reimported_business_listing_records_email_invites_without_accounts(
    wallet, monkeypatch, sku_prefix, supplier_status, expected_status,
):
    uid = 23
    email = "invite@example.com"
    supplier_id = sku_prefix + bot.SELLER_ONE_BUSINESS_API_ID.removeprefix("w1_")
    mapping = {"api_product_id": supplier_id, "provider_id": "default", "name": "ChatGPT Business Slot",
               "selling_price": 5.5, "enabled": True, "last_stock": 3, "category_id": bot.DEFAULT_CATEGORY_ID}
    monkeypatch.setattr(bot, "find_api_shop_mapping", lambda _: mapping)
    monkeypatch.setattr(bot, "user_wallet", {uid: 11.0})
    monkeypatch.setattr(bot, "get_seller_api_provider", lambda _: {"enabled": True, "configured": True, "type": "telegram_buyer"})
    monkeypatch.setattr(bot, "validate_api_shop_purchase", lambda *args: None)
    monkeypatch.setattr(bot, "_validate_buyer_api_config", lambda _: {"type": "telegram_buyer", "api_key": "test"})
    monkeypatch.setattr(bot, "buyer_api_endpoint", lambda *args: "https://supplier.invalid/purchase")
    monkeypatch.setattr(bot, "seller_api_purchase_path", lambda _: "/purchase")
    notify_failure = AsyncMock()
    monkeypatch.setattr(bot, "notify_admin_api_purchase_failure", notify_failure)

    def upstream(url, *, json, **options):
        assert json["product_id"] == bot.SELLER_ONE_BUSINESS_API_ID and json["customer_email"] == email
        assert options["allow_redirects"] is False
        assert json["webhook_url"].startswith(bot.PUBLIC_SITE_URL + bot.business_slot_delivery.PATH_PREFIX)
        return Mock(status_code=200, ok=True, json=lambda: {
            "success": True, "data": {"orderCode": "API_ORDER_TEST", "status": supplier_status},
        })

    post = Mock(side_effect=upstream)
    monkeypatch.setattr(bot.requests, "post", post)
    args = (wallet, uid, "reimported", 1, [email])
    assert asyncio.run(bot.process_api_shop_purchase(*args, request_key="invite-1")) is True
    assert asyncio.run(bot.process_api_shop_purchase(*args, request_key="invite-1")) is False
    post.assert_called_once()
    notify_failure.assert_not_awaited()
    saved = database.load_state()
    order, = saved["all_orders"]
    assert order["status"] == expected_status
    assert order["seller_order_code"] == "API_ORDER_TEST"
    assert order["activation_emails"] == [email]
    assert not order.get("delivery_review_required")
    assert not order.get("delivered_items")
    assert saved["user_wallet"][str(uid)] == 5.5



def test_seller1_gemini_slot_uses_pending_receipt_and_authenticated_completion(wallet, monkeypatch):
    uid, email = 23, "gemini-buyer@example.com"
    sku = "fixture-gemini-six-month"
    name = "Slot Gemini AI Pro 5TB 6 Months (24H Warranty)"
    mapping = {"api_product_id": sku, "provider_id": "default", "name": name,
               "selling_price": 4.5, "enabled": True, "last_stock": 999,
               "is_slot_product": True, "category_id": bot.DEFAULT_CATEGORY_ID}
    monkeypatch.setattr(bot, "api_product_mappings", {sku: mapping})
    monkeypatch.setattr(bot, "find_api_shop_mapping", lambda _: mapping)
    monkeypatch.setattr(bot, "user_wallet", {uid: 10.0})
    provider = {"enabled": True, "configured": True, "type": "telegram_buyer", "api_key": "test"}
    monkeypatch.setattr(bot, "get_seller_api_provider", lambda *_: provider)
    monkeypatch.setattr(bot, "_validate_buyer_api_config", lambda *_: provider)
    monkeypatch.setattr(bot, "validate_api_shop_purchase", lambda *args: None)
    monkeypatch.setattr(bot, "buyer_api_endpoint", lambda *args: "https://supplier.invalid/purchase")
    monkeypatch.setattr(bot, "seller_api_purchase_path", lambda *_: "/purchase")
    failure = AsyncMock()
    monkeypatch.setattr(bot, "notify_admin_api_purchase_failure", failure)

    def upstream(url, *, json, **options):
        assert json["product_id"] == sku and json["customer_email"] == email
        assert json["quantity"] == 1 and options["allow_redirects"] is False
        assert json["webhook_url"].startswith(bot.PUBLIC_SITE_URL + bot.business_slot_delivery.PATH_PREFIX)
        saved, = database.load_state()["all_orders"]
        assert saved["supplier_product_id"] == sku
        assert saved["seller_one_slot_product_name"] == name
        assert json["webhook_url"].rsplit("/", 1)[-1] not in repr(saved)
        return Mock(status_code=200, ok=True, json=lambda: {
            "success": True, "data": {"orderCode": 19892, "status": "pending", "accounts": []},
        })

    post = Mock(side_effect=upstream)
    monkeypatch.setattr(bot.requests, "post", post)
    args = (wallet, uid, "gemini", 1, [email])
    assert asyncio.run(bot.process_api_shop_purchase(*args, request_key="gemini-1")) is True
    assert asyncio.run(bot.process_api_shop_purchase(*args, request_key="gemini-1")) is False
    post.assert_called_once()
    failure.assert_not_awaited()
    saved = database.load_state()
    order, = saved["all_orders"]
    assert order["status"] == "Processing" and order["seller_order_code"] == "19892"
    assert not order.get("delivery_review_required")
    assert saved["user_wallet"][str(uid)] == 5.5
    assert len(saved["all_transactions"]) == 1
    assert saved["all_transactions"][0]["meta"]["fulfillment_status"] == "processing"
    for admin_id in bot.ADMIN_IDS:
        receipts = [c.args[1] for c in wallet.bot.send_message.await_args_list if c.args[0] == admin_id
                    and "NEW SLOT ORDER" in c.args[1]]
        assert len(receipts) == 1
        assert name in receipts[0] and f"Shop order: #{order['id']}" in receipts[0]
        assert email in receipts[0] and "Seller 1 order: #19892" in receipts[0]
    buyer = [c.args[1] for c in wallet.bot.send_message.await_args_list if c.args[0] == uid]
    assert sum(name in m and "confirmed!" in m for m in buyer) == 1
    token = post.call_args.kwargs["json"]["webhook_url"].rsplit("/", 1)[-1]
    completion = {"success": True, "event": "order_completed", "status": "completed",
                  "orderCode": 19892, "email": email}
    assert bot.business_slot_delivery.apply_webhook(bot, token, completion)[0] == 200
    assert bot.business_slot_delivery.apply_webhook(bot, token, completion)[0] == 200
    asyncio.run(bot.business_slot_delivery.send_completion(bot, wallet.bot, bot.all_orders[0]))
    asyncio.run(bot.business_slot_delivery.send_completion(bot, wallet.bot, bot.all_orders[0]))
    after = database.load_state()
    assert after["all_orders"][0]["status"] == "Invite Sent"
    assert after["all_transactions"][0]["meta"]["fulfillment_status"] == "completed"
    assert after["user_wallet"][str(uid)] == 5.5
    buyer = [c.args[1] for c in wallet.bot.send_message.await_args_list if c.args[0] == uid]
    assert sum(name in m and "Order Completed!" in m for m in buyer) == 1
    assert not any("ChatGPT Business" in m for m in buyer)
