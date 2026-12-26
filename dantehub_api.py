"""Dante Hub v1: isolated provider, durable idempotent checkout and delivery polling.

Only an admin-imported product may be bought. No credentials, raw HTTP errors,
or supplier details are written to logs. All chargeable POSTs use a saved ref.
"""
import asyncio
import copy
import hashlib
import re
import secrets
import threading
import time
import uuid
from collections import defaultdict, deque
from decimal import Decimal, InvalidOperation
from urllib.parse import quote

PROVIDER_TYPE = "dantehub_v1"
PROVIDER_ID = "seller_4"
BASE_URL = "https://dantehub.shop/api/public/v1"
TEST_NAME = "test api for developers"
TEST_REF = "supremeleader-dantehub-connect-v1"
CURRENCIES = {"USD", "USDT"}
_CACHE = {}
_CACHE_LOCK = threading.Lock()
_RATE_LOCK = threading.Lock()
_CALLS = defaultdict(deque)
_ACTIVE = set()
_NOTICE_ACTIVE = set()
# Preserve the seller's aggregate cap; use short initial polls with bounded backoff.
_POLL_DELAYS = (5, 5, 5, 10, 10, 20, 30)
_RETRY_DELAYS = (5, 10, 20, 30, 60, 120)
_TEST_LOCK = threading.Lock()


class DanteError(Exception):
    def __init__(self, code="unavailable", *, uncertain=False):
        self.code = code
        self.uncertain = uncertain
        super().__init__("Dante Hub: " + code.replace("_", " "))


def money(value):
    try:
        if isinstance(value, bool):
            raise ValueError
        d = Decimal(str(value))
        if not d.is_finite() or d < 0:
            raise ValueError
        return d
    except (InvalidOperation, ValueError, TypeError):
        raise DanteError("invalid_response") from None


def _uuid(value):
    try:
        return isinstance(value, str) and str(uuid.UUID(value)) == value.lower()
    except (ValueError, AttributeError):
        return False


def _fingerprint(provider):
    if (provider.get("id") != PROVIDER_ID or provider.get("type") != PROVIDER_TYPE
            or not provider.get("enabled") or provider.get("base_url") != BASE_URL
            or not provider.get("api_key")):
        raise DanteError("invalid_configuration")
    return hashlib.sha256(provider["api_key"].encode()).hexdigest()


def request(provider, method, path, body=None, transport=None):
    key_id = _fingerprint(provider)
    with _RATE_LOCK:
        calls = _CALLS[key_id]
        now = time.monotonic()
        while calls and now - calls[0] >= 60:
            calls.popleft()
        if len(calls) >= 45:
            raise DanteError("rate_limited", uncertain=True)
        calls.append(now)
    if transport is None:
        import requests
        transport = requests.request
    try:
        response = transport(method, BASE_URL + path,
                             headers={"Authorization": "Bearer " + provider["api_key"],
                                      "Accept": "application/json"},
                             json=body, timeout=(5, 15), allow_redirects=False)
        status = response.status_code
        payload = response.json()
    except Exception:
        raise DanteError("transport_or_response_error", uncertain=True) from None
    if isinstance(payload, dict) and payload.get("ok") is True and status in {200, 201}:
        return payload
    allowed = {"not_found", "insufficient_balance", "out_of_stock", "quote_changed",
               "ref_conflict", "currency_unsupported", "payment_pending",
               "catalogue_unavailable", "invalid_request", "unauthorized",
               "invalid_product", "invalid_quantity", "rate_limited"}
    error = payload.get("error") if isinstance(payload, dict) else None
    code = error.get("code") if isinstance(error, dict) else None
    if status == 404:
        code = "not_found"
    elif status == 401 or status == 403:
        code = "unauthorized"
    elif status == 429:
        code = "rate_limited"
    elif code not in allowed:
        code = "supplier_error"
    raise DanteError(code, uncertain=status >= 500 or status == 429 or status < 400
                     or code == "payment_pending")


def _product(row):
    if (not isinstance(row, dict) or not _uuid(row.get("id"))
            or not isinstance(row.get("title"), str) or not row["title"].strip()
            or type(row.get("in_stock")) is not bool
            or not isinstance(row.get("currency"), str)):
        raise DanteError("invalid_catalogue")
    stock = row.get("stock")
    if stock is not None and (type(stock) is not int or stock < 0):
        raise DanteError("invalid_catalogue")
    price = money(row.get("price"))
    stale = row.get("stock_is_stale") is True or row.get("stock_status") == "stale"
    available = row["in_stock"] and (stock != 0 or stale)
    return {"id": row["id"], "name": row["title"], "description": str(row.get("description") or ""),
            "price": float(price), "currency": row["currency"].upper(),
            "stock": (0 if not available else None if stale else stock),
            "_dante_available": available, "_dante_stale": stale,
            "_dante_test": row["title"].strip().casefold() == TEST_NAME,
            "_dante_cost": str(price), "_seller_provider_id": PROVIDER_ID,
            "requires_customer_email": False, "is_slot_product": False}


def catalogue(provider):
    fingerprint = _fingerprint(provider)
    with _CACHE_LOCK:
        cached = _CACHE.get(fingerprint)
        if cached and time.monotonic() - cached[0] < 60:
            return copy.deepcopy(cached[1])
        data = request(provider, "GET", "/products")
        rows = data.get("products")
        if not isinstance(rows, list):
            raise DanteError("invalid_catalogue")
        products = [_product(row) for row in rows]
        if len({p["id"] for p in products}) != len(products):
            raise DanteError("invalid_catalogue")
        _CACHE[fingerprint] = (time.monotonic(), products)
        return copy.deepcopy(products)


def products(provider):
    rows = [p for p in catalogue(provider) if not p["_dante_test"]
            and p["currency"] in CURRENCIES and money(p["_dante_cost"]) > 0]
    return rows, len(rows)


def balance(provider):
    data = request(provider, "GET", "/balance")
    currency = data.get("currency")
    if currency not in CURRENCIES:
        raise DanteError("unsupported_currency")
    return {"balance": float(money(data.get("balance"))), "currency": currency,
            "walletCurrency": currency}


def mapping_snapshot(product):
    if product.get("_seller_provider_id") != PROVIDER_ID:
        return {}
    return {"api_stock_known": product.get("stock") is not None,
            "dante_currency": product.get("currency"),
            "dante_stock_stale": product.get("_dante_stale") is True}


def _find_product(provider, product_id, qty):
    if not _uuid(product_id) or type(qty) is not int or not 1 <= qty <= 20:
        raise DanteError("invalid_product_or_quantity")
    p = next((p for p in catalogue(provider) if p["id"] == product_id), None)
    if (not p or p["_dante_test"] or p["currency"] not in CURRENCIES
            or not p["_dante_available"] or p["stock"] == 0
            or (p["stock"] is not None and p["stock"] < qty)):
        raise DanteError("product_unavailable")
    return p


def preflight(provider, mapping, qty, total):
    p = _find_product(provider, mapping.get("api_product_id"), qty)
    cost = money(p["_dante_cost"])
    if cost <= 0 or cost * qty > money(total):
        raise DanteError("supplier_price_changed")
    # Existing admin price is the maximum authorized cost, not the sell price.
    if money(mapping.get("api_cost")) != cost:
        raise DanteError("supplier_price_changed")
    wallet = balance(provider)
    if wallet["currency"] != p["currency"] or money(wallet["balance"]) < cost * qty:
        raise DanteError("supplier_balance_unavailable")
    return {"currency": p["currency"], "unit_cost": str(cost)}


def prepare(order, tx, preflight_quote):
    """Called inside the existing atomic wallet reservation, before commit."""
    order.update(dante_ref="shop-" + secrets.token_hex(24), dante_state="prepared",
                 dante_currency=preflight_quote["currency"], dante_unit_cost=preflight_quote["unit_cost"],
                 dante_attempts=0, dante_next_poll=0, dante_poll_count=0, status="Processing")
    order.pop("failure_category", None)
    tx["meta"]["fulfillment_status"] = "processing"


def _valid_order(order, provider_order, *, permit_empty_delivery=False):
    o = provider_order
    if (not isinstance(o, dict) or not isinstance(o.get("order_id"), str)
            or not re.fullmatch(r"[A-Za-z0-9._:-]{1,128}", o["order_id"])
            or o.get("ref") != order["dante_ref"]
            or o.get("product_id") != order["api_product_id"] or type(o.get("qty")) is not int
            or o["qty"] != order["qty"] or o.get("currency") != order["dante_currency"]
            or (order.get("seller_order_code") and o["order_id"] != order["seller_order_code"])
            or money(o.get("unit_price")) != money(order["dante_unit_cost"])
            or money(o.get("total")) != money(order["dante_unit_cost"]) * order["qty"]
            or o.get("status") not in {"pending_payment", "processing", "delivered", "cancelled"}):
        raise DanteError("order_mismatch")
    if o["status"] == "delivered" and not _has_delivery(o) and not permit_empty_delivery:
        raise DanteError("delivery_missing", uncertain=True)
    return o


def _has_delivery(response):
    return isinstance(response.get("delivery"), str) and bool(response["delivery"].strip())


def _lookup(provider, ref):
    return request(provider, "GET", "/orders/" + quote(ref, safe="")).get("order")


def _submit(provider, order):
    return request(provider, "POST", "/orders", {"product_id": order["api_product_id"],
                   "qty": order["qty"], "ref": order["dante_ref"]}).get("order")


def _active(order):
    return (order.get("provider_id") == PROVIDER_ID and order.get("dante_ref")
            and order.get("dante_state") in {"prepared", "waiting", "delivery"}
            and order.get("status") in {"Processing", "Paid - Awaiting Delivery"}
            and not any(order.get(k) for k in ("admin_resolution", "refunded_at", "refunded_amount")))


def _transaction(shop, order):
    matches = [tx for tx in shop.all_transactions if tx.get("type") == "Wallet Purchase"
               and str(tx.get("user_id")) == str(order.get("user_id"))
               and str((tx.get("meta") or {}).get("order_id")) == str(order.get("id"))
               and tx.get("status") in {"Reserved", "Completed"}]
    return matches[0] if len(matches) == 1 else None


def _save(shop, order, tx, **changes):
    old_order, old_tx = copy.deepcopy(order), copy.deepcopy(tx)
    order.update(changes, updated_at=shop.now_dt())
    if order["dante_state"] == "done":
        tx.update(status="Completed", updated_at=shop.now_dt())
        tx["meta"]["fulfillment_status"] = "completed"
    elif order["dante_state"] == "review":
        tx["meta"]["fulfillment_status"] = "pending_support"
    try:
        shop._sync_manual_order_to_user(order)
        shop._sync_transaction_to_user(tx)
        shop.save_bot_state_strict()
    except Exception:
        order.clear()
        order.update(old_order)
        tx.clear()
        tx.update(old_tx)
        shop._sync_manual_order_to_user(order)
        shop._sync_transaction_to_user(tx)
        raise


async def _review(shop, bot, order, tx, code):
    _save(shop, order, tx, dante_state="review", status="pending_support",
          delivery_review_required=True, failure_category="supplier_outcome_unknown")
    for admin in shop.ADMIN_IDS:
        try:
            await bot.send_message(admin, f"Dante Hub order #{order['id']} needs review ({code}). Check supplier before retry/refund.",
                                   reply_markup=shop.order_review_keyboard(order))
        except Exception:
            pass
    try:
        await bot.send_message(order["user_id"], f"Order #{order['id']} is awaiting support review. We will update you.")
    except Exception:
        pass


def _backoff(delays, attempts):
    return delays[min(max(0, int(attempts)), len(delays)-1)]


def _retry_after(error, default):
    # Telegram RetryAfter is seconds (or timedelta); never retry before it.
    try:
        value = getattr(error, "retry_after", 0)
        seconds = value.total_seconds() if hasattr(value, "total_seconds") else float(value)
        if seconds > 0:
            return max(default, seconds + 1)
    except (TypeError, ValueError, OverflowError):
        pass
    return default


def _defer_supplier(shop, order, tx, *, rate_limited=False):
    failures = int(order.get("dante_supplier_failures", 0))
    delay = _backoff(_RETRY_DELAYS, failures)
    if rate_limited:
        delay = max(30, delay)
    _save(shop, order, tx, dante_supplier_failures=failures+1,
          dante_next_poll=time.time()+delay)


def _notice_active(order):
    return (order.get("provider_id") == PROVIDER_ID and bool(order.get("dante_ref"))
            and order.get("dante_state") == "done" and order.get("status") == "Completed"
            and order.get("dante_admin_notice_pending") is True
            and not any(order.get(k) for k in ("admin_resolution", "refunded_at", "refunded_amount")))


def _save_notice(shop, order, **changes):
    # Notice bookkeeping does not alter the transaction or completion timestamp.
    old = copy.deepcopy(order)
    order.update(changes)
    try:
        shop._sync_manual_order_to_user(order)
        shop.save_bot_state_strict()
    except Exception:
        order.clear()
        order.update(old)
        shop._sync_manual_order_to_user(order)
        raise


class _NoticeBot:
    """Use the existing exact admin sale formatter, with durable per-admin ACKs."""
    def __init__(self, shop, bot, order, pending):
        self.shop, self.bot, self.order, self.pending = shop, bot, order, pending
        self.retry_at = 0

    async def send_message(self, *, chat_id, **kwargs):
        recipient = str(chat_id)
        if recipient not in self.pending or not _notice_active(self.order) or self.retry_at > time.time():
            return
        try:
            await self.bot.send_message(chat_id=chat_id, **kwargs)
        except Exception as error:
            self.retry_at = max(self.retry_at, time.time()+_retry_after(error, 0))
            raise
        sent = set(self.order.get("dante_admin_notified", []))
        sent.add(recipient)
        _save_notice(self.shop, self.order, dante_admin_notified=sorted(sent))
        self.pending.discard(recipient)


async def notify_admin_sale(shop, bot, order):
    """Retry only unacknowledged recipients; never replay historical completed sales."""
    oid = str(order.get("id"))
    if oid in _NOTICE_ACTIVE or not _notice_active(order):
        return
    _NOTICE_ACTIVE.add(oid)
    try:
        pending = {str(admin) for admin in shop.ADMIN_IDS} - set(order.get("dante_admin_notified", []))
        if not pending:
            _save_notice(shop, order, dante_admin_notice_pending=False)
            return
        attempts = int(order.get("dante_admin_notice_attempts", 0))
        _save_notice(shop, order, dante_admin_notice_attempts=attempts+1,
                     dante_admin_notice_due=time.time()+_backoff(_RETRY_DELAYS, attempts))
        # Use order-time selling price and actual confirmed supplier cost, not a
        # mapping which the admin may have renamed/repriced/deleted since checkout.
        mapping = {"provider_id": PROVIDER_ID, "api_product_id": order["api_product_id"],
                   "name": order.get("product") or "Product", "api_cost": order["dante_unit_cost"]}
        notice_bot = _NoticeBot(shop, bot, order, pending)
        await shop.notify_admin_api_purchase_success(
            notice_bot, int(order["user_id"]), order, mapping,
            int(order["qty"]), order["unit_price"], order["total"],
            order.get("seller_order_code", ""), int(order["qty"]))
        if not pending:
            _save_notice(shop, order, dante_admin_notice_pending=False)
        elif notice_bot.retry_at > order.get("dante_admin_notice_due", 0):
            _save_notice(shop, order, dante_admin_notice_due=notice_bot.retry_at)
    except Exception as error:
        print("Dante Hub admin notice deferred:", type(error).__name__)
    finally:
        _NOTICE_ACTIVE.discard(oid)


async def _deliver(shop, bot, order, tx):
    # Save the exact delivery before any Telegram send. Resume chunk cursor after restart.
    text = order["delivered_items"][0]
    parts = [text[i:i+1800] for i in range(0, len(text), 1800)]
    for i in range(int(order.get("dante_delivered_parts", 0)), len(parts)):
        if not _active(order):
            return
        await bot.send_message(order["user_id"], parts[i], parse_mode=None)
        # ACK and cursor are persisted before the next chunk. A timeout before
        # Telegram ACK is ambiguous, so a retry may repeat a message but never a purchase.
        _save(shop, order, tx, dante_delivered_parts=i+1, dante_delivery_failures=0)
    if not _active(order):
        return
    if not order.get("dante_receipt_sent"):
        await bot.send_message(order["user_id"], f"✅ Order #{order['id']} completed.")
        _save(shop, order, tx, dante_receipt_sent=True)
    stamp = shop.order_support.utc_now().isoformat()
    _save(shop, order, tx, dante_state="done", status="Completed",
          support_delivered_at=stamp, telegram_delivery_confirmed_at=stamp,
          dante_admin_notice_pending=True, dante_admin_notice_due=0,
          dante_admin_notified=[], dante_admin_notice_attempts=0)
    shop.update_user_profile(int(order["user_id"]))


async def advance(shop, bot, provider, order):
    oid = str(order.get("id"))
    if oid in _ACTIVE or not _active(order):
        return
    tx = _transaction(shop, order)
    if tx is None:
        return
    _ACTIVE.add(oid)
    try:
        if order["dante_state"] == "delivery":
            # Saved delivery is independent of the supplier's API availability.
            await _deliver(shop, bot, order, tx)
            return
        # Before an uncertain create, persist the deadline. When the supplier
        # already acknowledged this order, a GET is read-only: only the
        # resulting state needs saving, avoiding an extra full DB snapshot.
        polls = int(order.get("dante_poll_count", 0))
        if not order.get("seller_order_code"):
            _save(shop, order, tx, dante_next_poll=time.time()+5)
        try:
            response = await asyncio.to_thread(_lookup, provider, order["dante_ref"])
        except DanteError as error:
            if error.code == "not_found" and order.get("seller_order_code"):
                # A verified existing order must never be purchased again.
                # The provider supports GET by order ID as well as by reference.
                try:
                    response = await asyncio.to_thread(_lookup, provider, order["seller_order_code"])
                except DanteError as fallback_error:
                    if not _active(order):
                        return
                    if fallback_error.code == "not_found" or fallback_error.uncertain:
                        _defer_supplier(shop, order, tx, rate_limited=fallback_error.code == "rate_limited")
                        return
                    await _review(shop, bot, order, tx, fallback_error.code)
                    return
            elif error.code == "not_found":
                if order.get("dante_attempts", 0) >= 3:
                    await _review(shop, bot, order, tx, "order_not_found")
                    return
                if not _active(order):
                    return
                _save(shop, order, tx, dante_attempts=order.get("dante_attempts", 0)+1, dante_state="waiting")
                try:
                    response = await asyncio.to_thread(_submit, provider, order)
                except DanteError as submit_error:
                    if not _active(order):
                        return
                    if submit_error.uncertain:
                        _defer_supplier(shop, order, tx, rate_limited=submit_error.code == "rate_limited")
                        return
                    await _review(shop, bot, order, tx, submit_error.code)
                    return
            else:
                if not _active(order):
                    return
                if error.uncertain:
                    _defer_supplier(shop, order, tx, rate_limited=error.code == "rate_limited")
                    return
                await _review(shop, bot, order, tx, error.code)
                return
        if not _active(order):
            return
        try:
            result = _valid_order(order, response, permit_empty_delivery=True)
        except DanteError as error:
            if error.uncertain:
                _defer_supplier(shop, order, tx)
            else:
                await _review(shop, bot, order, tx, error.code)
            return
        state, reference = result["status"], result["order_id"]
        _save(shop, order, tx, seller_order_code=reference, payment_reference=reference,
              dante_state="waiting", seller_status=state, dante_supplier_failures=0,
              dante_poll_count=polls+1, dante_next_poll=time.time()+_backoff(_POLL_DELAYS, polls))
        if state == "cancelled":
            await _review(shop, bot, order, tx, "cancelled")
        elif state == "delivered" and _has_delivery(result):
            _save(shop, order, tx, dante_state="delivery", status="Paid - Awaiting Delivery",
                  delivered_items=[result["delivery"]], dante_delivered_parts=0,
                  dante_delivery_failures=0, dante_next_poll=0)
            await _deliver(shop, bot, order, tx)
        # Delivered without usable payload is still a verified known order:
        # retain its ID and keep polling rather than sending empty details.
    except Exception as error:
        # Never log raw response or delivered credentials.
        print("Dante Hub reconciliation deferred:", type(error).__name__)
        if _active(order) and order.get("dante_state") == "delivery":
            failures = int(order.get("dante_delivery_failures", 0))
            try:
                retry = _retry_after(error, _backoff(_RETRY_DELAYS, failures))
                _save(shop, order, tx, dante_delivery_failures=failures+1,
                      dante_next_poll=time.time()+retry)
            except Exception as save_error:
                print("Dante Hub retry-state save deferred:", type(save_error).__name__)
    finally:
        _ACTIVE.discard(oid)


async def checkout(shop, context, user_id, mapping, quantity, unit_price, total, request_key, provider):
    try:
        q = await asyncio.to_thread(preflight, provider, mapping, quantity, total)
    except DanteError:
        await context.bot.send_message(user_id, "This product is temporarily unavailable. No payment was taken.")
        return False
    reservation = shop.reserve_mapped_wallet_purchase(user_id, mapping, quantity, unit_price, total,
                                                       request_key, dante_quote=q)
    if reservation is None:
        await context.bot.send_message(user_id, "This payment could not be reserved or was already submitted.")
        return False
    order, _ = reservation
    shop.user_state[user_id] = {"step": "main"}
    try:
        await context.bot.send_message(user_id, f"⏳ Order #{order['id']} confirmed. We'll notify you when delivery is ready.")
    except Exception:
        pass
    await advance(shop, context.bot, provider, order)
    return True


async def reconcile_job(context):
    shop = context.job.data
    provider = None
    try:
        provider = shop.get_seller_api_provider(PROVIDER_ID)
        _fingerprint(provider)
    except Exception:
        provider = None
    now = time.time()
    # Delivery from already-saved credentials and admin notifications must
    # continue even if the supplier API is disabled/inaccessible.
    due = sorted((o for o in shop.all_orders if _active(o)
                  and o.get("dante_next_poll", 0) <= now
                  and (provider is not None or o.get("dante_state") == "delivery")
                  and str(o.get("id")) not in _ACTIVE),
                 key=lambda o: (o.get("dante_state") != "delivery", o.get("dante_next_poll", 0)))
    slots = max(0, 4-len(_ACTIVE))
    if slots and due:
        # Independent orders run concurrently; slow vendor I/O doesn't serialise deliveries.
        await asyncio.gather(*(advance(shop, context.bot, provider, order) for order in due[:slots]))
    notices = sorted((o for o in shop.all_orders if _notice_active(o)
                      and o.get("dante_admin_notice_due", 0) <= time.time()
                      and str(o.get("id")) not in _NOTICE_ACTIVE),
                     key=lambda o: o.get("dante_admin_notice_due", 0))
    if notices:
        await asyncio.gather(*(notify_admin_sale(shop, context.bot, o) for o in notices[:2]))


def test_order(provider):
    """One fixed synthetic ref, never a real catalogue product or customer wallet."""
    if not _TEST_LOCK.acquire(blocking=False):
        raise DanteError("test_in_progress")
    try:
        try:
            result = _lookup(provider, TEST_REF)
        except DanteError as e:
            if e.code != "not_found":
                raise
            matches = [p for p in catalogue(provider) if p["_dante_test"]
                       and p["currency"] == "USDT" and money(p["_dante_cost"]) == Decimal("0.01")
                       and p["_dante_available"]]
            if len(matches) != 1:
                raise DanteError("synthetic_test_not_available")
            wallet = balance(provider)
            if wallet["currency"] != "USDT" or money(wallet["balance"]) < Decimal("0.01"):
                raise DanteError("insufficient_balance")
            p = matches[0]
            expected = {"dante_ref": TEST_REF, "api_product_id": p["id"], "qty": 1,
                        "dante_currency": "USDT", "dante_unit_cost": "0.01"}
            result = _submit(provider, expected)
            _valid_order(expected, result)
        if (not isinstance(result, dict) or result.get("ref") != TEST_REF or result.get("qty") != 1
                or result.get("currency") != "USDT" or money(result.get("total")) != Decimal("0.01")
                or money(result.get("unit_price")) != Decimal("0.01")
                or result.get("status") not in {"pending_payment", "processing", "delivered", "cancelled"}):
            raise DanteError("test_order_mismatch")
        return (result["status"], isinstance(result.get("delivery"), str) and bool(result["delivery"].strip()))
    finally:
        _TEST_LOCK.release()
