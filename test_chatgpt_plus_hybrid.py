"""Staging regressions for the existing ChatGPT Plus listing and reseller ID."""
import asyncio
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import bot
from test_wallet_checkout import checkout, pg, shop, wallet  # noqa: F401


@pytest.fixture
def hybrid(wallet, monkeypatch):
    product = {
        "name": "ChatGPT Plus",
        "price": 3.50,
        "category_id": bot.DEFAULT_CATEGORY_ID,
        "accounts": [{"raw_line": "local-fixture"}],
        "display_stock": 1,
    }
    sku = bot.CHATGPT_PLUS_SELLER_ONE_ID
    mapping = {
        "name": "ChatGPT Plus 1 Month",
        "provider_id": "default",
        "api_product_id": sku,
        "enabled": True,
        "category_id": bot.DEFAULT_CATEGORY_ID,
        "api_cost": 1.74,
        "selling_price": 4.99,
        "last_stock": 8,
    }
    monkeypatch.setattr(bot, "PRODUCTS", {"p1": product})
    monkeypatch.setattr(bot, "product_order", ["p1"])
    monkeypatch.setattr(bot, "shop_order", ["product:p1", f"api_product:{sku}"])
    monkeypatch.setattr(bot, "api_product_mappings", {sku: mapping})
    monkeypatch.setattr(bot, "seller_api_clients", {"fixture": {"name": "Fixture", "wallet_balance": 21.0}})
    monkeypatch.setattr(bot, "seller_api_orders", [])
    monkeypatch.setattr(bot, "seller_api_transactions", [])
    monkeypatch.setattr(bot, "seller_api_client_purchase_in_progress", set())
    monkeypatch.setattr(bot, "seller_api_server_settings", {"next_order_number": 1})
    monkeypatch.setattr(bot, "user_wallet", {23: 21.0})
    monkeypatch.setattr(bot, "get_seller_api_provider", lambda _: {
        "enabled": True, "configured": True, "type": "telegram_buyer",
    })
    monkeypatch.setattr(bot, "get_seller_api_provider_status", lambda _: {})
    monkeypatch.setattr(bot, "notify_admin_seller_api_sale", AsyncMock())
    monkeypatch.setattr(bot, "notify_admin_api_purchase_success", AsyncMock())
    monkeypatch.setattr(bot, "send_allocated_accounts", AsyncMock())
    monkeypatch.setattr(bot, "send_warzone_delivery", AsyncMock(return_value=True))
    quote = Mock(return_value=([{"_id": sku, "name": "ChatGPT Plus 1 Month",
                                "walletPricing": 1.74, "stats": {"available": 8}}], 1))
    monkeypatch.setattr(bot, "fetch_buyer_api_products", quote)
    supplier = Mock(return_value={"accounts": ["supplier-fixture"], "order_code": "supplier-order-fixture",
                                  "remaining_stock": 7})
    monkeypatch.setattr(bot, "purchase_buyer_api_product", supplier)
    return product, mapping, wallet, quote, supplier


def test_reseller_old_id_prioritizes_manual_then_delivers_supplier(hybrid):
    product, mapping, wallet, quote, supplier = hybrid

    async def buy():
        return await bot.process_seller_api_client_purchase(
            wallet.bot, "fixture", {"product_id": "local_p1", "quantity": 1},
        )

    assert bot.build_seller_api_product_list()[0]["stats"]["available"] == 1
    status, local = asyncio.run(buy())
    assert status == 200 and local["accounts"] == ["local-fixture"] and local["balance"] == 17.50
    quote.assert_not_called()
    supplier.assert_not_called()
    status, upstream = asyncio.run(buy())
    assert status == 200 and upstream["accounts"] == ["supplier-fixture"] and upstream["balance"] == 14.00
    assert set(local) == set(upstream)
    assert bot.seller_api_orders[-1]["product_id"] == "local_p1"
    assert bot.seller_api_orders[-1]["upstream_order_codes"] == ["supplier-order-fixture"]
    supplier.assert_called_once_with(mapping["api_product_id"], 1, None, "default")
    alias = bot.seller_api_public_mapped_product_id(mapping)
    assert bot.seller_api_resolve_product(alias) == ("local", "p1", product)


def test_zero_supplier_stock_or_removal_keeps_listing_and_admin_can_restock(hybrid):
    product, mapping, _, _, supplier = hybrid
    assert bot.visible_root_catalog_items() == ["product:p1"]
    assert len(bot.build_seller_api_product_list()) == 1
    product["accounts"].clear()
    for change in [{"last_stock": 0}, {"last_stock": 8, "seller_missing": True, "enabled": False}]:
        mapping.update(change)
        items = bot.build_seller_api_product_list()
        assert items[0]["_id"] == "local_p1" and items[0]["stats"]["available"] == 0
        assert bot.visible_root_catalog_items() == ["product:p1"]
        assert bot.customer_product_stock("p1") == 0
    product["accounts"].append({"raw_line": "restocked-fixture"})
    assert bot.customer_product_stock("p1") == 1
    assert bot.build_seller_api_product_list()[0]["stats"]["available"] == 1
    supplier.assert_not_called()


def test_reseller_live_price_surge_does_not_debit(hybrid):
    product, mapping, wallet, quote, supplier = hybrid
    product["accounts"].clear()
    quote.return_value = ([{"_id": mapping["api_product_id"], "walletPricing": 4.25,
                           "stats": {"available": 8}}], 1)
    status, body = asyncio.run(bot.process_seller_api_client_purchase(
        wallet.bot, "fixture", {"product_id": "local_p1", "quantity": 1},
    ))
    assert status == 409 and body["error"] == "out_of_stock"
    assert bot.seller_api_client_active_balance(bot.seller_api_clients["fixture"]) == Decimal("21.00")
    assert bot.seller_api_orders == []
    supplier.assert_not_called()


def test_retail_uses_manual_then_supplier_at_local_price_and_never_repeats(hybrid):
    product, mapping, wallet, quote, supplier = hybrid
    assert asyncio.run(bot.process_wallet_purchase(checkout(31), wallet, 23, "p1", 1, 3.50))
    supplier.assert_not_called()
    quote.assert_not_called()
    assert not product["accounts"]
    assert not asyncio.run(bot.process_wallet_purchase(checkout(31), wallet, 23, "p1", 1, 3.50))
    supplier.assert_not_called()
    assert asyncio.run(bot.process_wallet_purchase(checkout(32), wallet, 23, "p1", 1, 3.50))
    assert not asyncio.run(bot.process_wallet_purchase(checkout(32), wallet, 23, "p1", 1, 3.50))
    assert bot.wallet_balance_usd(23) == Decimal("14.00")
    assert bot.all_orders[-1]["seller_order_code"] == "supplier-order-fixture"
    assert bot.all_orders[-1]["product_id"] == "p1"
    supplier.assert_called_once()



def test_existing_admin_bulk_input_replenishes_local_stock(hybrid, monkeypatch):
    product, _, wallet, _, supplier = hybrid
    product["accounts"].clear()
    monkeypatch.setattr(bot, "admin_temp", {23: {"selected_product_id": "p1"}})
    monkeypatch.setattr(bot, "user_state", {23: {"step": "stock_add_bulk_input"}})
    monkeypatch.setattr(bot, "user_mode", {23: "admin"})
    monkeypatch.setattr(bot, "is_admin", lambda uid: uid == 23)
    monkeypatch.setattr(bot, "ensure_user", Mock())
    monkeypatch.setattr(bot, "notify_waiters_for_product", AsyncMock())
    message = SimpleNamespace(text="stock-fixture-a\nstock-fixture-b", reply_text=AsyncMock())
    update = SimpleNamespace(effective_user=SimpleNamespace(id=23), message=message)
    context = SimpleNamespace(bot=wallet.bot, user_data={})
    asyncio.run(bot.handle_text(update, context))
    assert bot.get_product_stock("p1") == 2
    assert bot.customer_product_stock("p1") == 2
    assert "Bulk accounts added" in message.reply_text.await_args.args[0]
    supplier.assert_not_called()
