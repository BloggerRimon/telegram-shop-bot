"""Read-only support details and order-time warranty policy snapshots."""
import re
import unicodedata
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

DHAKA = ZoneInfo("Asia/Dhaka")
UTC = timezone.utc
WARRANTY = r"(?:warranty|guarantee|replacement\s+window|bảo\s+hành|\bBH\b|ও[য়য়]ারেন্টি|ওয়ারেন্টি|গ্যারান্টি)"
WINDOW = r"(?P<amount>[0-9]{1,4})[\s-]*(?P<unit>hours?|hrs?|h|days?|d|weeks?|w|giờ|ngày|ঘণ্টা|ঘন্টা|দিন)(?!\w)"
RULE = re.compile(
    rf"{WARRANTY}\s*[:=–—-]?\s*(?:for\s+)?(?:the\s+first\s+|first\s+)?{WINDOW}"
    rf"|{WINDOW.replace('amount', 'before_amount').replace('unit', 'before_unit')}\s+{WARRANTY}",
    re.IGNORECASE,
)
NO_WARRANTY = re.compile(rf"\bno\s+{WARRANTY}|{WARRANTY}\s*[:=–—-]\s*(?:none|n/?a)\b|không\s+{WARRANTY}", re.I)
WINDOW_RE = re.compile(WINDOW, re.I)
DELIVERY_START = re.compile(r"(?:after|from|of|since|upon|starting\s+(?:from|at))\s+(?:(?:the|you|your|order)\s+)*(?:deliver(?:y|ed)?|receiv(?:e|ed|ing)|receipt|invite\s+sent)|kể\s+từ\s+khi\s+(?:nhận|receiv(?:e|ed|ing))|ডেলিভারির\s+পর", re.I)
PURCHASE_START = re.compile(r"(?:after|from|of|since|upon|starting\s+(?:from|at))\s+(?:(?:the|you|your|order)\s+)*(?:purchase|payment|paying)|ক্রয়ের\s+পর|কেনার\s+পর", re.I)
OTHER_START = re.compile(r"\b(?:activat\w*|first\s+(?:log[ -]?in|use)|claim\w*)\b", re.I)
EMAIL = re.compile(r"(?<![\w.+-])([\w.!#$%&'*+/=?^`{|}~-]+)@([\w-]+(?:\.[\w-]+)+)", re.ASCII)


def utc_now():
    return datetime.now(UTC)


def as_utc(value):
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    if not isinstance(value, datetime):
        return None
    # Existing production order timestamps were written using the UTC server clock.
    return (value if value.tzinfo else value.replace(tzinfo=UTC)).astimezone(UTC)


def dhaka_time(value):
    return value.astimezone(DHAKA).strftime("%d %b %Y · %I:%M:%S %p") if value else "Not recorded"


def elapsed_text(delta):
    seconds = max(0, int(delta.total_seconds()))
    days, seconds = divmod(seconds, 86400)
    hours, seconds = divmod(seconds, 3600)
    minutes = seconds // 60
    parts = [f"{value}{unit}" for value, unit in [(days, "d"), (hours, "h"), (minutes, "m")] if value]
    return " ".join(parts) if parts else "<1m"


def warranty_snapshot(product, language="en"):
    rich = product.get("details_rich")
    translated = product.get("details_i18n")
    details = translated.get(language) if isinstance(translated, dict) else None
    if not details:
        details = (rich.get("text") if isinstance(rich, dict) else None) or product.get("details")
    if isinstance(details, list):
        details = "\n".join(str(item) for item in details)
    name = product.get("custom_name") or product.get("name") or ""
    captions = product.get("name_i18n")
    if isinstance(captions, dict):
        name = captions.get(language) or name
    text = unicodedata.normalize("NFKC", f"{name}\n{details or ''}")
    windows = set()
    start_options = set()
    no_warranty = False
    unresolved = False
    for line in re.split(r"[\r\n|]+", text):
        if not re.search(WARRANTY, line, re.I):
            continue
        if NO_WARRANTY.search(line):
            no_warranty = True
            unresolved |= bool(WINDOW_RE.search(line))
        matches = list(RULE.finditer(line))
        if not matches:
            # A warranty heading or policy without a clear duration merits review.
            unresolved |= not NO_WARRANTY.search(line)
            continue
        if DELIVERY_START.search(line):
            start_options.add("delivery")
        if PURCHASE_START.search(line):
            start_options.add("purchase")
        if OTHER_START.search(line) or re.search(r"\b(?:up to|between|or|unless|varies)\b", line, re.I):
            unresolved = True
        for match in matches:
            amount = int(match["amount"] or match["before_amount"])
            unit = (match["unit"] or match["before_unit"]).casefold()
            seconds = 604800 if unit.startswith("w") else 86400 if unit.startswith("d") or unit in {"ngày", "দিন"} else 3600
            if amount:
                windows.add(amount * seconds)
        # Extra durations after the warranty label can indicate a range or alternative.
        if re.search(r"\d+\s*[-–—/]\s*\d+", line) or len(list(WINDOW_RE.finditer(line))) > len(matches) and re.search(r"\b(?:to|or)\b", line, re.I):
            unresolved = True
    if no_warranty and not windows and not unresolved:
        return {"state": "none"}
    if len(windows) == 1 and len(start_options) <= 1 and not no_warranty and not unresolved:
        return {"state": "fixed", "seconds": windows.pop(), "start": next(iter(start_options), "purchase")}
    return {"state": "review"}


def warranty_details(order, paid, delivered, now):
    policy = order.get("support_warranty") or {}
    status = str(order.get("status") or "").casefold()
    if (status in {"failed", "rejected", "cancelled", "canceled", "refunded"}
            or "refund" in status
            or (order.get("admin_resolution") or {}).get("kind") == "refund"):
        return "Not applicable · order cancelled, failed or refunded", None
    if policy.get("state") == "none":
        return "No warranty recorded in the sale terms", None
    if policy.get("state") != "fixed":
        return "Manual review · sale terms unavailable or unclear", None
    seconds = policy.get("seconds")
    if not isinstance(seconds, int) or not 0 < seconds <= 9999 * 604800:
        return "Manual review · sale terms unavailable or unclear", None
    start = delivered if policy.get("start") == "delivery" else paid
    if not start:
        return "Manual review · warranty start time not recorded", None
    deadline = start + timedelta(seconds=seconds)
    if not delivered:
        return "Delivery not confirmed · check before replacing", deadline
    if now >= deadline:
        return "Expired", deadline
    return f"Within time window · {elapsed_text(deadline - now)} left", deadline


def supplier_fulfillment(order, jero_orders):
    record = jero_orders.get(order.get("external_order_id")) or {}
    if str(record.get("order_id")) != str(order.get("id")) or str(record.get("user_id")) != str(order.get("user_id")):
        return {}
    return record


def supplier_refs(order, record):
    codes = order.get("seller_order_codes") or []
    if not isinstance(codes, (tuple, list)):
        codes = [codes]
    candidates = [*codes, *str(order.get("seller_order_code") or "").split(","), record.get("supplier_order_id")]
    for result in order.get("activation_results") or []:
        if isinstance(result, dict):
            candidates.extend([result.get("seller_order_code"), result.get("order_code")])
    return list(dict.fromkeys(str(code).strip() for code in candidates if code and str(code).strip()))


def find_matches(orders, jero_orders, term):
    term = term.strip()
    if not term or len(term) > 180:
        return []
    supplier = term.casefold().startswith("supplier:")
    if supplier:
        term = term.split(":", 1)[1].strip()
    local = term.removeprefix("#")
    if not supplier and re.fullmatch(r"[0-9]{1,19}", local):
        matches = [order for order in orders if str(order.get("id")) == str(int(local))]
        if matches or term.startswith("#"):
            return matches
    if not term or term.startswith("#"):
        return []
    return [
        order for order in orders
        if term in supplier_refs(order, supplier_fulfillment(order, jero_orders))
        or (not supplier and term == order.get("external_order_id"))
    ]


def delivery_time(order, record):
    return (as_utc(order.get("support_delivered_at"))
            or as_utc(order.get("telegram_delivery_confirmed_at"))
            or (as_utc(record.get("delivered_at")) if record.get("delivery_sent") else None)
            or (as_utc(order.get("fulfilled_at")) if order.get("status") == "Delivered" else None))


def uses_invites(order):
    return bool(order.get("business_invite") or order.get("status") == "Invite Sent")


def delivery_items(order, record):
    confirmed_delivery = bool(delivery_time(order, record))
    if uses_invites(order):
        items = order.get("activation_emails") or []
    elif confirmed_delivery:
        items = order.get("delivered_items") or []
    elif order.get("status") in {"Completed", "Partially Completed"} and order.get("payment_type") != "Cryptomus":
        # Older completed orders can have an account snapshot but no precise send time.
        items = order.get("delivered_items") or []
    else:
        items = []
    return items if isinstance(items, (list, tuple)) else []


def item_supplier_refs(order, refs, count):
    results = order.get("activation_results") or []
    if not results and len(refs) == 1:
        return refs * count
    if uses_invites(order):
        by_email = {}
        for result in results:
            if isinstance(result, dict) and result.get("email"):
                email = str(result["email"]).casefold()
                code = str(result.get("seller_order_code") or result.get("order_code") or "").strip()
                by_email[email] = code if email not in by_email else ""
        return [by_email.get(str(email).casefold(), "") for email in order.get("activation_emails") or []]
    mapped = []
    for result in results:
        if not isinstance(result, dict):
            return [""] * count
        code = str(result.get("seller_order_code") or result.get("order_code") or "").strip()
        quantity = result.get("delivered_count")
        if not isinstance(quantity, int) or not 0 <= quantity <= count - len(mapped):
            return [""] * count
        mapped.extend([code] * quantity)
    return mapped if len(mapped) == count else [""] * count


def masked_email(value):
    match = EMAIL.search(str(value))
    if not match:
        return ""
    user, domain = match.groups()
    return f"{user[0]}•••@{domain[0]}•••.{domain.rsplit('.', 1)[-1]}"
