"""Referral qualification from verified funding and recorded wallet movements."""
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import re

THRESHOLD = 1000
REWARD = 100

WALLET_DEBITS = {
    "Wallet Purchase", "Admin Deduct", "Seller API Purchase",
    "Seller API Admin Balance Remove", "Referral Reversal",
}
OTHER_CREDITS = {"Promo Bonus", "Admin Credit", "Seller API Admin Balance Add", "Referral Reward"}
WALLET_REFUNDS = {"Manual Order Refund", "Supplier Order Refund"}


def cents(value):
    try:
        amount = Decimal(str(value))
        if amount.is_finite() and 0 <= amount < 10**12:
            return int((amount * 100).to_integral_value(rounding=ROUND_HALF_UP))
    except (InvalidOperation, ValueError, TypeError):
        pass
    return 0


def dollars(amount):
    return float(Decimal(amount) / 100)


def timestamp(value):
    if isinstance(value, dict):
        value = value.get("__datetime__")
    try:
        dt = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
        return (dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt).timestamp()
    except (ValueError, TypeError, OverflowError, OSError):
        return 0


def stamp(value):
    return datetime.fromtimestamp(timestamp(value), timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC") if timestamp(value) else "—"


def referral_id(payload):
    match = re.fullmatch(r"(?:ref_)?([1-9][0-9]{0,15})", str(payload))
    return int(match[1]) if match else None


def transaction_time(tx):
    meta = tx.get("meta") or {}
    return timestamp(meta.get("credited_at") or tx.get("created_at"))


def wallet_debit(tx):
    return tx.get("type") in WALLET_DEBITS or (tx.get("meta") or {}).get("referral_wallet_debit") is True


def verified_deposit(tx):
    if tx.get("type") != "Deposit" or str(tx.get("status")).casefold() not in {"completed", "credited"}:
        return False
    meta = tx.get("meta") or {}
    return meta.get("referral_verified_deposit") is True


def payment_refs(tx):
    meta = tx.get("meta") or {}
    keys = ("payment_id", "order_id", "txid", "blockchain_txid", "idempotency_fingerprint", "refund_reference")
    return list(dict.fromkeys(str(meta[key])[:120] for key in keys if meta.get(key)))


def fulfillment(order, jero_orders):
    if order.get("payment_type") != "Wallet" or order.get("delivery_review_required"):
        return False
    status = order.get("status")
    supplier = jero_orders.get(order.get("external_order_id"))
    if supplier is not None:
        if not supplier.get("delivery_sent") or supplier.get("reconciliation_required"):
            return False
        if status == "Partially Completed":
            return cents(order.get("refunded_amount")) > 0
        return status == "Completed"
    if order.get("business_invite"):
        return status == "Invite Sent"
    if order.get("delivery_type") == "manual":
        return status == "Delivered"
    return status == "Completed" and bool(order.get("telegram_delivery_confirmed_at"))


def wallet_progress(transactions, orders, jero_orders, balance):
    """Reconstruct spend from this new buyer's recorded movements, other funds first."""
    cash = other = 0
    evidence = {}
    purchases = {}
    refunded = defaultdict(int)
    seen = set()
    seen_refunds = set()
    unexplained = False
    for tx in sorted(transactions, key=lambda item: (transaction_time(item), item.get("id", 0))):
        tx_id = tx.get("id")
        if tx_id in seen:
            continue
        seen.add(tx_id)
        amount = cents(tx.get("amount"))
        meta = tx.get("meta") or {}
        kind = tx.get("type")
        order_id = str(meta.get("order_id") or "")
        status = str(tx.get("status"))
        if not amount:
            continue
        if kind == "Deposit":
            verified = verified_deposit(tx)
            if status.casefold() in {"completed", "credited"}:
                if verified:
                    cash += amount
                else:
                    other += amount
            evidence[f"deposit:{tx_id}"] = {
                "type": "Deposit", "at": transaction_time(tx), "status": status, "amount": amount,
                "eligible": amount if verified else 0, "refs": payment_refs(tx),
            }
        elif kind in OTHER_CREDITS:
            other += amount
        elif wallet_debit(tx):
            from_other = min(other, amount)
            from_cash = min(cash, amount - from_other)
            unexplained |= from_cash + from_other != amount
            other -= from_other
            cash -= from_cash
            if kind == "Wallet Purchase" and order_id:
                purchases[order_id] = (amount, from_cash, from_other, tx_id)
        elif kind in WALLET_REFUNDS:
            ref = str(meta.get("refund_reference") or tx_id)
            if ref in seen_refunds:
                continue
            seen_refunds.add(ref)
            purchase = purchases.get(order_id)
            remaining = max(0, purchase[1] - refunded[order_id]) if purchase else 0
            cash_back = min(remaining, amount)
            if status == "Completed":
                cash += cash_back
                other += amount - cash_back
                refunded[order_id] += cash_back
            evidence[f"refund:{tx_id}"] = {
                "type": "Wallet refund", "at": transaction_time(tx), "status": status, "amount": amount,
                "eligible": -cash_back if status == "Completed" else 0, "order_id": order_id,
                "refs": payment_refs(tx), "actor": meta.get("refunded_by_admin_id"),
            }
    qualifying_orders = []
    waiting = False
    for order_id, (paid, funded, _, tx_id) in purchases.items():
        order = orders.get(order_id) or {}
        status = str(order.get("status") or "Unlinked order")
        resolution = order.get("admin_resolution") or {}
        external_refund = 0
        if resolution.get("kind") == "refund" and resolution.get("source") == "admin_attested":
            external_refund = min(funded, cents(resolution.get("amount")))
            evidence[f"external-refund:{order_id}"] = {
                "type": "Admin recorded external refund", "at": timestamp(resolution.get("at")),
                "status": "Recorded", "amount": cents(resolution.get("amount")), "eligible": -external_refund,
                "order_id": order_id, "actor": resolution.get("admin_id"),
            }
        net = max(0, funded - max(refunded[order_id], external_refund))
        complete = fulfillment(order, jero_orders) and net > 0
        waiting |= not complete and net > 0 and status in {
            "Processing", "Awaiting Manual Delivery", "Paid - Awaiting Delivery", "pending_support",
        }
        if complete:
            qualifying_orders.append((timestamp(order.get("updated_at")), int(order_id), net))
        references = [str(order[key])[:120] for key in ("payment_reference", "seller_order_code", "refund_transaction_reference") if order.get(key)]
        evidence[f"order:{order_id}"] = {
            "type": "Order", "at": timestamp(order.get("updated_at") or order.get("created_at")),
            "status": status, "amount": paid, "funded": funded, "eligible": net if complete else 0,
            "order_id": order_id, "refs": list(dict.fromkeys(references)), "wallet_tx_id": tx_id,
            "product": str(order.get("product") or "")[:100],
        }
    eligible = 0
    qualifying_order_id = None
    for _, order_id, amount in sorted(qualifying_orders):
        eligible += amount
        if qualifying_order_id is None and eligible >= THRESHOLD:
            qualifying_order_id = order_id
    review = unexplained or cash + other != cents(balance)
    return {
        "eligible": eligible, "evidence": evidence, "review": review,
        "waiting": waiting, "mismatch": cash + other - cents(balance),
        "qualifying_order_id": qualifying_order_id,
    }


def recoverable_reward(award, transactions, current_balance):
    """Assume later debits spent this reward first. Recover only the provably unused remainder."""
    tx_id = award.get("tx_id")
    if not tx_id:
        return 0
    debits = sum(cents(tx.get("amount")) for tx in transactions if tx.get("id", 0) > tx_id and wallet_debit(tx))
    return max(0, min(award.get("credited", 0) - debits, cents(current_balance)))


def status(record):
    if record.get("review"):
        return "Needs review"
    if record.get("reversal"):
        return "Reversed"
    if record.get("award"):
        return "Rewarded"
    if not record.get("joined_at"):
        return "Channel verification pending"
    if record.get("waiting"):
        return "Awaiting fulfillment"
    return "Awaiting eligible purchases"
