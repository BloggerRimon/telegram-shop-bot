"""Regression tests for referral funding, qualification and atomic wallet writes."""
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import Mock

import bot
import database
import referral_program
import referrals
from test_cryptomus_idempotency import pg, shop  # noqa: F401


def transaction(tid, kind, amount, **meta):
    return {"id": tid, "type": kind, "amount": amount, "meta": meta, "status": "Completed"}


def order(oid, status="Completed"):
    return {"id": oid, "user_id": 23, "payment_type": "Wallet", "status": status,
            "telegram_delivery_confirmed_at": "2026-12-09T12:00:00"}


def test_multi_order_funding_excludes_promo_and_waits_for_delivery():
    txs = [transaction(1, "Deposit", 10, referral_verified_deposit=True),
           transaction(2, "Promo Bonus", 3), transaction(3, "Wallet Purchase", 7, order_id=10),
           transaction(4, "Wallet Purchase", 3, order_id=11), transaction(5, "Wallet Purchase", 3, order_id=12)]
    orders = {str(i): order(i) for i in (10, 11, 12)}
    orders["12"]["status"] = "Paid - Awaiting Delivery"
    pending = referrals.wallet_progress(txs, orders, {}, 0)
    assert pending["eligible"] == 700
    assert pending["waiting"]
    assert pending["evidence"]["order:10"]["funded"] == 400
    orders["12"]["status"] = "Completed"
    delivered = referrals.wallet_progress(txs, orders, {}, 0)
    assert delivered["eligible"] == 1000
    assert not delivered["review"]


def test_unverified_credit_never_qualifies_and_unknown_movement_requires_review():
    txs = [transaction(1, "Deposit", 10), transaction(2, "Wallet Purchase", 10, order_id=10)]
    orders = {"10": order(10)}
    assert referrals.wallet_progress(txs, orders, {}, 0)["eligible"] == 0
    assert referrals.wallet_progress(txs, orders, {}, 5)["review"]


def test_partial_refund_restores_its_funding_and_is_counted_once():
    txs = [transaction(1, "Deposit", 10, referral_verified_deposit=True),
           transaction(2, "Wallet Purchase", 10, order_id=10),
           transaction(3, "Supplier Order Refund", 2, order_id=10, refund_reference="refund-1"),
           transaction(4, "Supplier Order Refund", 2, order_id=10, refund_reference="refund-1")]
    result = referrals.wallet_progress(txs, {"10": order(10)}, {}, 2)
    assert result["eligible"] == 800
    assert result["evidence"]["refund:3"]["eligible"] == -200
    assert "refund:4" not in result["evidence"]


def test_first_valid_attribution_survives_channel_wait():
    fake = SimpleNamespace(USE_DATABASE=True, all_users={5, 6, 7}, user_profiles={}, user_wallet={},
                           referral_records={}, topup_credit_lock=bot.topup_credit_lock, save_bot_state_strict=Mock())
    update = SimpleNamespace(effective_chat=SimpleNamespace(type="private"), effective_user=SimpleNamespace(id=8))
    referral_program.capture(fake, update, ["ref_8"])
    assert not fake.referral_records
    referral_program.capture(fake, update, ["ref_5"])
    referral_program.capture(fake, update, ["ref_6"])
    assert fake.referral_records["8"]["referrer"] == 5
    assert referrals.status(fake.referral_records["8"]) == "Channel verification pending"
    referral_program.register(fake, 8)
    assert referrals.status(fake.referral_records["8"]) == "Awaiting eligible purchases"
    update.effective_user.id = 7
    referral_program.capture(fake, update, ["ref_5"])
    assert "7" not in fake.referral_records


def test_atomic_award_restart_and_reversal(shop, monkeypatch):
    monkeypatch.setattr(bot, "user_wallet", {23: 0, 50: 15})
    monkeypatch.setattr(bot, "referral_records", {"23": {
        "buyer": 23, "referrer": 50, "started_at": referral_program.now(), "joined_at": referral_program.now(),
    }})
    bot.add_transaction_record(23, "Deposit", 10, "Completed", {"referral_verified_deposit": True})
    bot.add_transaction_record(23, "Wallet Purchase", 4, "Completed", {"order_id": 10})
    bot.add_transaction_record(23, "Wallet Purchase", 6, "Completed", {"order_id": 11})
    bot.all_orders.extend([order(10), order(11)])
    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(lambda _: referral_program.reconcile(bot), range(2)))
    saved = database.load_state()
    assert saved["user_wallet"]["50"] == 16
    assert saved["referral_records"]["23"]["award"]["credited"] == 100
    assert len([t for t in saved["all_transactions"] if t["type"] == "Referral Reward"]) == 1
    assert referral_program.claim_notice(bot, "23")
    assert not referral_program.claim_notice(bot, "23")
    bot.referral_records.clear()
    bot.referral_records.update(database.load_state()["referral_records"])
    referral_program.reconcile(bot)
    assert bot.user_wallet[50] == 16
    bot.user_wallet[23] = 1
    bot.add_transaction_record(23, "Supplier Order Refund", 1, "Completed", {"order_id": 11, "refund_reference": "once"})
    referral_program.reconcile(bot)
    referral_program.reconcile(bot)
    saved = database.load_state()
    assert saved["user_wallet"]["50"] == 15
    assert saved["referral_records"]["23"]["eligible"] == 900
    assert len([t for t in saved["all_transactions"] if t["type"] == "Referral Reversal"]) == 1


def test_referral_purchase_with_real_checkout_waits_until_fulfilled(shop, monkeypatch):
    import asyncio
    from unittest.mock import AsyncMock

    monkeypatch.setattr(bot, "user_wallet", {23: 10, 50: 2})
    monkeypatch.setattr(bot, "referral_records", {"23": {
        "buyer": 23, "referrer": 50, "started_at": referral_program.now(), "joined_at": referral_program.now(),
    }})
    bot.add_transaction_record(23, "Deposit", 10, "Completed", {"referral_verified_deposit": True})
    started, release = asyncio.Event(), asyncio.Event()

    async def deliver(*args):
        started.set()
        await release.wait()

    monkeypatch.setattr(bot, "send_allocated_accounts", deliver)
    query = SimpleNamespace(data="buy_qty_test_1", message=SimpleNamespace(message_id=12, chat_id=23, reply_text=AsyncMock()))
    context = SimpleNamespace(bot=bot.app_instance.bot)

    async def purchase():
        task = asyncio.create_task(bot.process_wallet_purchase(query, context, 23, "test", 1, 10))
        await started.wait()
        assert not referral_program.reconcile(bot)
        assert bot.user_wallet[50] == 2
        release.set()
        assert await task

    asyncio.run(asyncio.wait_for(purchase(), timeout=4))
    referral_program.reconcile(bot)
    assert bot.user_wallet[50] == 3
    assert database.load_state()["referral_records"]["23"]["award"]["order_id"] == bot.all_orders[0]["id"]


def test_reversal_only_recovers_proven_unused_reward():
    award = {"tx_id": 3, "credited": 100}
    assert referrals.recoverable_reward(award, [], 20) == 100
    spent = [transaction(4, "Wallet Purchase", 1, order_id=9), transaction(5, "Deposit", 10)]
    assert referrals.recoverable_reward(award, spent, 20) == 0
