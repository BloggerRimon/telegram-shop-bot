"""Seller One email-activation Slot completion; independent of other supplier/payment flows.

Contract: https://mytodolist.id.vn/api/telegram-buyer/docs, sections 2.3-2.4.
The provider documents no signature or order-status endpoint. An independent
secret capability URL per submitted email is therefore used, with an exact
email and (when known) orderCode check. Only a hash of the capability is saved.
No retry of a chargeable supplier purchase, no refund, and no wallet mutation.
"""
import asyncio
import copy
import hashlib
import hmac
import json
import re
import secrets
import time
from urllib.parse import urlsplit

PATH_PREFIX = "/webhook/seller-one-business/"
MAX_BODY = 16384
PENDING_STATES = {"Processing", "pending_support"}
FAILURE_STATES = {"failed", "failure", "error", "cancelled", "canceled", "refunded", "rejected"}
COMPLETE_STATES = {"completed", "invite_sent", "invited", "delivered", "fulfilled"}
_NOTICE_IN_FLIGHT = set()
_NOTICE_RETRY_AT = {}
_ADMIN_NOTICE_IN_FLIGHT = set()
_ADMIN_NOTICE_RETRY_AT = {}


def valid_reference(value):
    # Some supplier receipts represent order IDs as integers.
    if type(value) is int and value > 0:
        value = str(value)
    return value if isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,100}", value) else ""


def is_supplier_invitation_slot(mapping):
    """Use supplier slot metadata, never an admin's custom name or buyer_input.
    Older imports may have only the supplier name and the requires-email flag.
    A regular email-input product is not necessarily an invitation product.
    """
    if not isinstance(mapping, dict):
        return False
    flags = lambda keys: any(mapping.get(k) is True or str(mapping.get(k)).strip().lower() in {"1", "true", "yes", "slot", "on"} for k in keys)
    slot = flags(("is_slot_product", "isSlotProduct"))
    email = flags(("requires_customer_email", "requiresCustomerEmail"))
    words = set(re.sub(r"[^a-z0-9]+", " ", str(mapping.get("name") or "").casefold()).split())
    return slot or ("slot" in words and email)


def is_supplier_business_slot(mapping):
    """Compatibility: preserve the established Business message wording."""
    if not is_supplier_invitation_slot(mapping):
        return False
    name = re.sub(r"[^a-z0-9]+", " ", str(mapping.get("name") or "").casefold()).strip()
    name = re.sub(r"\bchat\s+gpt\b", "chatgpt", name)
    return {"chatgpt", "business"} <= set(name.split())


def _non_business_slot_name(shop, mapping, order, supplier_id):
    # Keep existing Business notices and callback records compatible.
    if supplier_id == shop.SELLER_ONE_BUSINESS_API_ID or is_supplier_business_slot(mapping):
        return ""
    raw = order.get("product") or mapping.get("custom_name") or mapping.get("name") or "Email Activation Slot"
    return " ".join(str(raw).split())[:200] or "Email Activation Slot"


def _sources(payload):
    if not isinstance(payload, dict):
        return []
    sources = [payload]
    for key in ("data", "result", "order", "orderData"):
        val = payload.get(key)
        if isinstance(val, dict):
            sources.append(val)
            for child in ("order", "orderData"):
                if isinstance(val.get(child), dict):
                    sources.append(val[child])
    return sources


def order_reference(payload):
    refs = {ref for source in _sources(payload)
            for key in ("orderCode", "order_code", "orderId", "order_id")
            if (ref := valid_reference(source.get(key)))}
    return next(iter(refs)) if len(refs) == 1 else ""


def parse_purchase(payload):
    """A receipt is never proof of delivery unless it explicitly says so."""
    sources = _sources(payload)
    ref = order_reference(payload)
    statuses = {str(source.get("status") or "").strip().lower() for source in sources}
    flags = [source.get("success") for source in sources if "success" in source]
    if not ref or True not in flags or any(flag is not True for flag in flags) or statuses & FAILURE_STATES:
        return None
    return {"order_code": ref, "activation_status":
            "invite_sent" if statuses & COMPLETE_STATES else "pending_approval"}


def _hash(token):
    return hashlib.sha256(token.encode("ascii")).hexdigest()


def _active(order):
    return (order.get("provider_id") == "default" and order.get("business_invite") is True
            and bool(order.get("business_slot_attempts"))
            and order.get("status") in PENDING_STATES
            and not order.get("admin_resolution") and not order.get("refunded_at")
            and not order.get("refunded_amount"))


def _complete_order(order):
    return (order.get("provider_id") == "default" and order.get("business_invite") is True
            and bool(order.get("business_slot_attempts"))
            and order.get("status") == "Invite Sent"
            and all(a["status"] == "invite_sent" for a in order["business_slot_attempts"])
            and not order.get("admin_resolution") and not order.get("refunded_at")
            and not order.get("refunded_amount"))


def _transaction(shop, order):
    matches = [tx for tx in shop.all_transactions
               if str(tx.get("user_id")) == str(order.get("user_id"))
               and tx.get("type") == "Wallet Purchase"
               and str((tx.get("meta") or {}).get("order_id")) == str(order.get("id"))
               and tx.get("status") in {"Reserved", "Completed"}]
    return matches[0] if len(matches) == 1 else None


def _save(shop, order, tx, change):
    """Persist both canonical and customer copies; roll memory back on write failure."""
    old_order, old_tx = copy.deepcopy(order), copy.deepcopy(tx)
    try:
        change()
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


def _aggregate(shop, order, tx):
    attempts = order["business_slot_attempts"]
    codes = [a["order_code"] for a in attempts if a.get("order_code")]
    done = all(a["status"] == "invite_sent" for a in attempts)
    review = any(a["status"] in {"prepared", "pending_support"} for a in attempts)
    state = "invite_sent" if done else "pending_approval"
    order.update(status="Invite Sent" if done else "pending_support" if review else "Processing",
                 seller_activation_status=state, seller_status=state,
                 seller_order_codes=codes, seller_order_code=", ".join(codes),
                 payment_reference=", ".join(codes), updated_at=shop.now_dt(),
                 activation_results=[{"email": a["email"], "status": a["status"],
                                      "seller_order_code": a.get("order_code", ""), "delivered_count": 0}
                                     for a in attempts])
    if review:
        order.update(delivery_review_required=True, failure_category="supplier_outcome_unknown")
    else:
        order.pop("delivery_review_required", None)
        order.pop("failure_category", None)
    tx.update(status="Completed", updated_at=shop.now_dt())
    tx["meta"]["fulfillment_status"] = "completed" if done else "pending_support" if review else "processing"
    if (order.get("business_slot_receipt_version") == 2
            and not order.get("business_slot_confirmed_at")
            and all(a["status"] in {"pending_approval", "invite_sent"} for a in attempts)):
        order["business_slot_confirmation_pending"] = True
    if done:
        order.setdefault("support_delivered_at", shop.order_support.utc_now().isoformat())
        order.setdefault("business_slot_notice_pending", True)


def prepare(shop, order, tx, emails, *, supplier_product_id=None, legacy_admin_notice=False, slot_product_name=""):
    """Create durable per-email callback authentication before sending any POST."""
    base = shop.PUBLIC_SITE_URL.rstrip("/")
    parsed = urlsplit(base)
    if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password or parsed.path or parsed.query or parsed.fragment:
        raise ValueError("Invalid existing bot HTTPS callback origin")
    if (len(emails) != order.get("qty") or not emails or order.get("provider_id") != "default"
            or not all(shop.is_valid_customer_email(email) for email in emails)):
        raise ValueError("Invalid Business Slot reservation")
    supplier_product_id = valid_reference(supplier_product_id or shop.SELLER_ONE_BUSINESS_API_ID)
    if not supplier_product_id:
        raise ValueError("Missing validated Business Slot supplier ID")
    tokens = [secrets.token_urlsafe(32) for _ in emails]
    with shop.topup_credit_lock:
        if order.get("business_slot_attempts") or order.get("status") not in PENDING_STATES:
            raise ValueError("Business Slot reservation is not new")
        if _transaction(shop, order) is not tx or order.get("admin_resolution"):
            raise ValueError("Business Slot reservation transaction missing")
        def change():
            order.update(business_invite=True, supplier_product_id=supplier_product_id,
                         business_slot_receipt_version=2, business_slot_confirmation_pending=False,
                         business_slot_legacy_admin_notice=legacy_admin_notice,
                         business_slot_admin_notice_version=1, business_slot_admin_notices={},
                         activation_emails=list(emails),
                         business_slot_attempts=[{"email": email, "token_hash": _hash(token),
                                                  "status": "prepared", "order_code": ""}
                                                 for email, token in zip(emails, tokens)])
            if slot_product_name:
                order["seller_one_slot_product_name"] = slot_product_name
            _aggregate(shop, order, tx)
        _save(shop, order, tx, change)
    return [base + PATH_PREFIX + token for token in tokens]


def record_purchase(shop, order, index, result=None, error=None):
    with shop.topup_credit_lock:
        # A callback can win the race against the original HTTP response.
        if not _active(order):
            return
        tx = _transaction(shop, order)
        if tx is None:
            raise ValueError("Missing reserved Wallet Purchase")
        attempt = order["business_slot_attempts"][index]
        if attempt["status"] == "invite_sent":
            return
        ref = valid_reference((result or {}).get("order_code") if result else getattr(error, "order_code", ""))
        # Prevent a conflicting supplier reference becoming associated with another email.
        duplicate = bool(ref and any(a is not attempt and a.get("order_code") == ref
                                     for a in order["business_slot_attempts"]))
        def change():
            if duplicate or (attempt.get("order_code") and ref and attempt["order_code"] != ref):
                attempt["status"] = "pending_support"
            elif result and ref and result.get("activation_status") in {"invite_sent", "pending_approval"}:
                attempt.update(status=result["activation_status"], order_code=ref)
            else:
                attempt.update(status="pending_support", order_code=ref or attempt.get("order_code", ""))
            _aggregate(shop, order, tx)
        _save(shop, order, tx, change)


def apply_webhook(shop, token, payload):
    if not isinstance(token, str) or not re.fullmatch(r"[A-Za-z0-9_-]{43}", token):
        return 404, {"success": False}
    if (not isinstance(payload, dict) or payload.get("success") is not True
            or payload.get("event") != "order_completed" or payload.get("status") != "completed"):
        return 400, {"success": False}
    ref = valid_reference(payload.get("orderCode"))
    email = payload.get("email")
    if not ref or not isinstance(email, str):
        return 400, {"success": False}
    digest = _hash(token)
    with shop.topup_credit_lock:
        matches = [(order, attempt) for order in shop.all_orders
                   for attempt in order.get("business_slot_attempts", [])
                   if isinstance(attempt.get("token_hash"), str)
                   and hmac.compare_digest(attempt["token_hash"], digest)]
        if len(matches) != 1:
            return 404, {"success": False}
        order, attempt = matches[0]
        if (attempt["email"].casefold() != email.strip().casefold()
                or (attempt.get("order_code") and attempt["order_code"] != ref)
                or any(a is not attempt and a.get("order_code") == ref for a in order["business_slot_attempts"])):
            return 409, {"success": False}
        if not (_active(order) or _complete_order(order)):
            return 409, {"success": False}
        if attempt["status"] == "invite_sent":
            return 200, {"success": True}
        tx = _transaction(shop, order)
        if tx is None:
            return 409, {"success": False}
        def change():
            attempt.update(status="invite_sent", order_code=ref)
            _aggregate(shop, order, tx)
        try:
            _save(shop, order, tx, change)
        except Exception as exc:
            print(f"Business webhook save failed: {type(exc).__name__}")
            return 503, {"success": False}
        print(f"Business Slot callback accepted: order={order['id']}")
        return 200, {"success": True}


def legacy_recovery_attempts(shop, order):
    """Only old, already-paid, empty-delivery Seller 1 slots with proven references.
    This never treats an error or a supplier receipt alone as delivery proof.
    An admin must independently verify every invite before calling recovery.
    """
    if (order.get("provider_id") != "default" or order.get("status") != "pending_support"
            or order.get("failure_category") != "empty_delivery" or order.get("business_slot_attempts")
            or order.get("admin_resolution") or order.get("refunded_at") or order.get("refunded_amount")
            or order.get("delivered_items") or order.get("user_id") in shop.api_purchase_in_progress):
        return []
    mapping = shop.api_product_mappings.get(str(order.get("api_product_id") or ""))
    if not mapping or not shop.seller_one_business_checkout_id(mapping):
        return []
    emails, results = order.get("activation_emails"), order.get("activation_results")
    qty = order.get("qty")
    if (type(qty) is not int or qty < 1 or not isinstance(emails, list) or not isinstance(results, list)
            or len(emails) != qty or len(results) != qty):
        return []
    tx = _transaction(shop, order)
    if not tx or tx.get("status") != "Completed" or tx["meta"].get("fulfillment_status") != "pending_support":
        return []
    pairs = []
    for email, result in zip(emails, results):
        if (not isinstance(email, str) or not shop.is_valid_customer_email(email)
                or not isinstance(result, dict) or result.get("email") != email
                or result.get("status") not in {"pending_support","invite_sent"}
                or result.get("delivered_count",0) != 0):
            return []
        ref = valid_reference(result.get("seller_order_code"))
        if not ref or ref in {p["order_code"] for p in pairs}:
            return []
        pairs.append({"email":email, "order_code":ref, "status":"invite_sent"})
    codes = order.get("seller_order_codes")
    if not isinstance(codes,list) or [valid_reference(c) for c in codes] != [p["order_code"] for p in pairs]:
        return []
    return pairs


def recover_verified_legacy(shop, order, admin_id, expected):
    """Mark only explicitly admin-verified legacy invitations; no supplier POST."""
    if not shop.is_admin(admin_id):
        return False
    with shop.topup_credit_lock:
        pairs = legacy_recovery_attempts(shop,order)
        if not pairs or pairs != expected:
            return False
        tx = _transaction(shop, order)
        def change():
            order.update(business_invite=True, business_slot_attempts=copy.deepcopy(pairs),
                         business_slot_manually_verified_at=shop.now_dt(),
                         business_slot_manually_verified_by=admin_id)
            mapping = shop.api_product_mappings[str(order["api_product_id"])]
            label = _non_business_slot_name(shop, mapping, order, shop.seller_one_business_checkout_id(mapping))
            if label:
                order["seller_one_slot_product_name"] = label
            _aggregate(shop,order,tx)
        _save(shop,order,tx,change)
        return True


async def webhook(shop, token, payload):
    # Existing HTTP server schedules this coroutine on the bot event loop.
    return apply_webhook(shop, token, payload)


def receive_http(handler, shop, path):
    """Bounded, POST-only route; never log the secret URL or customer payload."""
    token = path.removeprefix(PATH_PREFIX)
    if not re.fullmatch(r"[A-Za-z0-9_-]{43}", token):
        handler._send_json(404, {"success": False})
        return
    try:
        length = int(handler.headers.get("Content-Length", ""))
    except (TypeError, ValueError):
        handler._send_json(400, {"success": False})
        return
    if not 0 < length <= MAX_BODY:
        handler._send_json(413, {"success": False})
        return
    try:
        handler.connection.settimeout(10)
        raw = handler.rfile.read(length)
        if len(raw) != length:
            raise ValueError("Incomplete body")
        payload = json.loads(raw.decode("utf-8"))
    except (ValueError, OSError):
        handler._send_json(400, {"success": False})
        return
    code, result = handler._run_bot_coroutine(webhook(shop, token, payload), timeout_seconds=30)
    handler._send_json(code, result)


def _notice_eligible(order):
    if not (_active(order) or _complete_order(order)):
        return False
    return bool(order.get("business_slot_confirmation_pending")
                or (_complete_order(order) and order.get("business_slot_notice_pending")))


async def send_completion(shop, bot, order):
    """Durable ordered customer notices: acceptance first, invitation second."""
    key = str(order.get("id"))
    if (key in _NOTICE_IN_FLIGHT or time.monotonic() < _NOTICE_RETRY_AT.get(key, 0)
            or not _notice_eligible(order)):
        return
    _NOTICE_IN_FLIGHT.add(key)
    try:
        emails = "\n".join(order["activation_emails"])
        slot_name = order.get("seller_one_slot_product_name")
        product_name = slot_name or "ChatGPT Business"
        invitation = "activation invitation" if slot_name else "workspace invitation"
        invite = "activation invitation" if slot_name else "workspace invite"
        if order.get("business_slot_confirmation_pending"):
            message = (f"✅ Order #{order['id']} confirmed!\n\n"
                       f"Your {product_name} order has been accepted. Activation email(s):\n{emails}\n\n"
                       f"We will notify you when the {invitation} has been sent. Please do not reorder.")
            if order.get("business_slot_legacy_admin_notice") and not _complete_order(order):
                message = ("✅ Order confirmed!\nWe aim to send your ChatGPT Business workspace invite to "
                           f"{emails} within 1–3 hours. Please check your inbox and spam folder.")
            await bot.send_message(order["user_id"], message)
            with shop.topup_credit_lock:
                tx = _transaction(shop, order)
                if tx is None or not (_active(order) or _complete_order(order)):
                    return
                def confirm():
                    order["business_slot_confirmation_pending"] = False
                    order["business_slot_confirmed_at"] = shop.now_dt()
                _save(shop, order, tx, confirm)
        if _complete_order(order) and order.get("business_slot_notice_pending"):
            await bot.send_message(order["user_id"],
                f"✅ Order Completed!\n\n{product_name} · Order #{order['id']}\n"
                f"Your {invite} has been sent to:\n{emails}\n\n"
                "Please check your email inbox and spam folder, then accept the invitation.")
            with shop.topup_credit_lock:
                tx = _transaction(shop, order)
                if tx is not None and _complete_order(order):
                    def change():
                        order["business_slot_notice_pending"] = False
                        order["business_slot_notified_at"] = shop.now_dt()
                    _save(shop, order, tx, change)
        _NOTICE_RETRY_AT.pop(key, None)
    except Exception as exc:
        _NOTICE_RETRY_AT[key] = time.monotonic() + 60
        print(f"Business Slot notification pending: {type(exc).__name__}")
    finally:
        _NOTICE_IN_FLIGHT.discard(key)


def _admin_receipt_snapshot(order):
    """A new receipt or a material reference/acceptance update, not every poll."""
    if order.get("business_slot_admin_notice_version") != 1:
        return None
    if not (_active(order) or _complete_order(order)):
        return None
    attempts = order["business_slot_attempts"]
    if any(a["status"] == "prepared" for a in attempts):
        return None
    accepted = all(a["status"] in {"pending_approval", "invite_sent"} for a in attempts)
    refs = [valid_reference(a.get("order_code")) for a in attempts]
    signature = hashlib.sha256(json.dumps([accepted, refs], separators=(",", ":")).encode()).hexdigest()
    status = ("Invite sent" if _complete_order(order) else
              "Accepted — awaiting invitation" if accepted else "Needs review — supplier outcome not confirmed")
    return signature, refs, status


def _admin_receipt_text(order, refs, status, *, update=False):
    slot_name = order.get("seller_one_slot_product_name")
    kind = "SLOT" if slot_name else "BUSINESS SLOT"
    title = f"🔄 {kind} ORDER UPDATE" if update else f"📦 NEW {kind} ORDER"
    lines = [title, "", f"Shop order: #{order['id']}", f"Product: {slot_name or 'ChatGPT Business Slot'}",
             f"Customer Telegram ID: {order['user_id']}", "Supplier: Seller API 1",
             f"Quantity: {order['qty']}", f"Status: {status}"]
    if order.get("total") is not None:
        lines.append(f"Payment: ${order['total']}")
    for i, (email, ref) in enumerate(zip(order["activation_emails"], refs), 1):
        lines.extend(["", f"Activation email{f' ({i})' if len(refs) > 1 else ''}: {email}",
                      f"Seller 1 order{f' ({i})' if len(refs) > 1 else ''}: "
                      f"{'#' + ref if ref else 'Not returned yet'}"])
    if "Needs review" in status:
        lines.extend(["", "Do not re-submit; verify the existing supplier order."])
    return "\n".join(lines)


async def send_admin_receipt(shop, bot, order):
    """Retry only missed admin receipts; never charge or retry a supplier purchase."""
    snapshot = _admin_receipt_snapshot(order)
    if not snapshot:
        return
    signature, refs, status = snapshot
    for admin_id in shop.ADMIN_IDS:
        admin_key = str(admin_id)
        key = (str(order["id"]), admin_key)
        previous = order.get("business_slot_admin_notices", {}).get(admin_key)
        if (previous == signature or key in _ADMIN_NOTICE_IN_FLIGHT
                or time.monotonic() < _ADMIN_NOTICE_RETRY_AT.get(key, 0)):
            continue
        _ADMIN_NOTICE_IN_FLIGHT.add(key)
        try:
            await bot.send_message(admin_id, _admin_receipt_text(order, refs, status, update=bool(previous)),
                                   reply_markup=shop.order_review_keyboard(order))
            with shop.topup_credit_lock:
                tx = _transaction(shop, order)
                if tx is not None and (_active(order) or _complete_order(order)):
                    def change():
                        order.setdefault("business_slot_admin_notices", {})[admin_key] = signature
                    _save(shop, order, tx, change)
            _ADMIN_NOTICE_RETRY_AT.pop(key, None)
        except Exception as exc:
            _ADMIN_NOTICE_RETRY_AT[key] = time.monotonic() + 60
            print(f"Business Slot admin receipt pending: {type(exc).__name__}")
        finally:
            _ADMIN_NOTICE_IN_FLIGHT.discard(key)


async def notify_job(context):
    shop = context.job.data
    for order in list(shop.all_orders):
        if _notice_eligible(order):
            await send_completion(shop, context.bot, order)
        if _admin_receipt_snapshot(order):
            await send_admin_receipt(shop, context.bot, order)


async def checkout(shop, context, mapping, order, tx, emails):
    """Only Seller One invitation slot checkout; normal account purchases unchanged."""
    user_id = int(order["user_id"])
    slot_name = ""
    try:
        supplier_id = shop.seller_one_business_checkout_id(mapping)
        if not supplier_id:
            raise ValueError("Seller 1 slot mapping is no longer recognized")
        slot_name = _non_business_slot_name(shop, mapping, order, supplier_id)
        urls = prepare(shop, order, tx, emails, supplier_product_id=supplier_id,
                       legacy_admin_notice=shop.is_admin_business_invite(mapping), slot_product_name=slot_name)
        print(f"Business Slot checkout routed: order={order['id']} supplier_product={supplier_id}")
        for index, (email, url) in enumerate(zip(emails, urls)):
            # Never submit an additional charge after an admin closes/refunds the order.
            if not _active(order):
                break
            try:
                result = await asyncio.to_thread(shop.purchase_buyer_api_product,
                    supplier_id, 1, email, "default", webhook_url=url)
            except shop.BuyerAPIError as exc:
                record_purchase(shop, order, index, error=exc)
            except Exception:
                error = shop.BuyerAPIError("Unknown supplier outcome.", "unknown")
                record_purchase(shop, order, index, error=error)
            else:
                record_purchase(shop, order, index, result=result)
    except Exception as exc:
        print(f"Business Slot checkout needs review: {type(exc).__name__}")
        # Do not re-submit or falsely say an already charged order failed.
        try:
            await context.bot.send_message(user_id, f"⏳ Order #{order['id']} is awaiting review. Please do not purchase again.")
        except Exception:
            pass
        for admin_id in shop.ADMIN_IDS:
            try:
                attempts = order.get("business_slot_attempts", [])
                refs = [valid_reference(a.get("order_code")) for a in attempts]
                review_order = dict(order, activation_emails=list(emails))
                if slot_name:
                    review_order["seller_one_slot_product_name"] = slot_name
                refs += [""] * max(0, len(emails) - len(refs))
                await context.bot.send_message(admin_id,
                    _admin_receipt_text(review_order, refs, "Needs review — checkout interrupted"),
                    reply_markup=shop.order_review_keyboard(order))
            except Exception:
                pass
        return False
    shop.update_user_profile(user_id)
    shop.user_state[user_id] = {"step": "main"}
    if _notice_eligible(order):
        await send_completion(shop, context.bot, order)
    elif _active(order) and order.get("status") == "pending_support":
        try:
            await context.bot.send_message(user_id,
                f"⏳ Order #{order['id']} received. We are verifying the supplier's response. "
                f"Please do not reorder. We will notify you when your {'activation invitation' if slot_name else 'workspace invite'} is sent.")
        except Exception as exc:
            print(f"Business Slot processing notice failed: {type(exc).__name__}")
    await send_admin_receipt(shop, context.bot, order)
    return order["status"] in {"Processing", "Invite Sent"}
