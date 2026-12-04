"""Read-only Binance Pay lookup and validation for personal USDT receipts."""
import hashlib
import hmac
import os
import re
from dataclasses import dataclass
from decimal import Decimal
from time import time
from urllib.parse import urlencode

import requests


ORDER_ID = re.compile(r"[0-9]{18}")
UID = re.compile(r"[0-9]{6,20}")
TRANSACTION_ID = re.compile(r"[A-Za-z0-9_-]{8,128}")
AMOUNT = re.compile(r"-?[0-9]{1,12}(?:\.[0-9]{1,8})?")
LOOKBACK_MS = 7 * 24 * 60 * 60 * 1000


@dataclass(frozen=True)
class Verification:
    status: str
    transaction_id: str | None = None
    amount: Decimal | None = None
    payer_uid: str | None = None
    transaction_time: int | None = None
    ownership_verified: bool = False
    payment_final: bool = False


def receiver_uid():
    value = os.getenv("BINANCE_PAY_RECEIVER_UID", "").strip()
    return value if UID.fullmatch(value) else None


def can_lookup():
    return bool(receiver_uid() and os.getenv("BINANCE_PAY_API_KEY", "").strip()
                and os.getenv("BINANCE_PAY_API_SECRET", "").strip())


def as_identifier(value):
    # JSON integers are exact in Python. Reject floats, booleans and coercions
    # such as scientific notation, which can corrupt 18-digit references.
    return str(value) if type(value) in (str, int) else ""


def as_amount(value):
    value = as_identifier(value)
    return Decimal(value) if AMOUNT.fullmatch(value) else None


def validate_history(payload, order, receiver, note, created_ms, expires_ms, now_ms):
    if not isinstance(payload, dict) or payload.get("success") is not True or payload.get("code") != "000000":
        return Verification("api_unavailable")
    rows = payload.get("data")
    if not isinstance(rows, list) or len(rows) > 100:
        return Verification("api_unavailable")
    matches = [row for row in rows if isinstance(row, dict) and as_identifier(row.get("orderId")) == order]
    if not matches:
        if len(rows) == 100 or any(not isinstance(row, dict) or not ORDER_ID.fullmatch(as_identifier(row.get("orderId"))) for row in rows):
            return Verification("history_incomplete")
        return Verification("not_found")
    if len(matches) != 1:
        return Verification("ambiguous")
    row = matches[0]
    payer = row.get("payerInfo")
    recipient = row.get("receiverInfo")
    payment_id = row.get("transactionId")
    paid_ms = row.get("transactionTime")
    amount = as_amount(row.get("amount"))
    fee = as_amount(row.get("totalPaymentFee"))
    payer_uid = as_identifier(payer.get("binanceId")) if isinstance(payer, dict) else ""
    final_states = ("COMPLETED", "SUCCESS", "SUCCESSFUL")
    if (
        row.get("orderType") != "C2C" or row.get("currency") != "USDT"
        or not isinstance(recipient, dict) or as_identifier(recipient.get("binanceId")) != receiver
        or not isinstance(payment_id, str) or not TRANSACTION_ID.fullmatch(payment_id)
        or type(paid_ms) is not int or not now_ms - LOOKBACK_MS <= paid_ms <= now_ms
        or amount is None or amount <= 0 or fee != 0
        or ("status" in row and row["status"] not in final_states)
        or not UID.fullmatch(payer_uid) or payer_uid == receiver
    ):
        return Verification("payment_inconclusive")
    if sum(isinstance(item, dict) and item.get("transactionId") == payment_id for item in rows) != 1:
        return Verification("ambiguous")
    returned_note = row.get("note")
    ownership = (
        isinstance(returned_note, str) and returned_note.isascii()
        and hmac.compare_digest(returned_note, note)
        and created_ms <= paid_ms <= expires_ms
    )
    if isinstance(returned_note, str) and returned_note.strip() and not ownership:
        return Verification("ownership_conflict", payment_id, amount, payer_uid, paid_ms)
    status = "ownership_verified" if ownership else "ownership_pending"
    return Verification(status, payment_id, amount, payer_uid, paid_ms, ownership, row.get("status") in final_states)


def lookup(order, receiver, note, created_ms, expires_ms):
    if not can_lookup() or not ORDER_ID.fullmatch(order):
        return Verification("api_unavailable")
    origin = "https://api1.binance.com"
    try:
        clock = requests.get(f"{origin}/api/v3/time", timeout=(3, 5), allow_redirects=False)
        now_ms = clock.json().get("serverTime") if clock.status_code == 200 else None
        if type(now_ms) is not int or abs(now_ms - int(time() * 1000)) > 60_000:
            return Verification("api_unavailable")
        params = urlencode({
            "startTime": now_ms - LOOKBACK_MS, "endTime": now_ms, "limit": 100,
            "recvWindow": 5000, "timestamp": now_ms,
        })
        signature = hmac.new(
            os.environ["BINANCE_PAY_API_SECRET"].strip().encode(), params.encode(), hashlib.sha256,
        ).hexdigest()
        response = requests.get(
            f"{origin}/sapi/v1/pay/transactions?{params}&signature={signature}",
            headers={"X-MBX-APIKEY": os.environ["BINANCE_PAY_API_KEY"].strip()},
            timeout=(3, 8), allow_redirects=False,
        )
        if response.status_code == 200:
            return validate_history(response.json(), order, receiver, note, created_ms, expires_ms, now_ms)
    except (requests.RequestException, ValueError, AttributeError):
        pass
    return Verification("api_unavailable")
