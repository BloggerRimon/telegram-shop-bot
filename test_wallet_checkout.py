"""Wallet regression tests against disposable PostgreSQL."""
import asyncio
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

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
    assert asyncio.run(purchase()) is False
    post.assert_called_once()
    saved = database.load_state()
    if mode == "not_sent":
        assert bot.wallet_balance_usd(23) == Decimal("3.60")
        assert saved["all_orders"] == saved["all_transactions"] == []
    else:
        assert bot.wallet_balance_usd(23) == Decimal("0.00")
        assert len(saved["all_orders"]) == len(saved["all_transactions"]) == 1
        assert saved["all_orders"][0]["status"] == ("Completed" if mode == "completed" else "pending_support")


def test_wallet_cent_arithmetic_reconstructs_legacy_float_and_exact_total(wallet, monkeypatch):
    assert bot.wallet_usd(0.1 + 0.2) == Decimal("0.30")
    assert bot.wallet_usd("3.59") < bot.wallet_usd(3.5999999999999996)
    monkeypatch.setattr(bot, "get_effective_unit_price", lambda *args: 1.2)
    _, total = bot.calculate_order_total("test", 3, 23)
    assert bot.wallet_usd(total) == Decimal("3.60")
