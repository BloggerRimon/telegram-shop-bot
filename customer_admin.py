"""Read-only customer lookup and order-resolution evidence for existing admin tools."""

from html import escape

REFERENCE_FIELDS = (
    "payment_reference", "refund_reference", "invoice_id", "invoice_uuid", "uuid",
    "payment_id", "txid", "tx_hash", "matched_txid", "sender_address",
    "from_address", "binance_id", "binance_payment_id", "binance_reference",
    "external_order_id", "seller_order_code", "order_id",
)


def references(record):
    for source in (record, record.get("meta"), record.get("metadata")):
        if isinstance(source, dict):
            for key in REFERENCE_FIELDS:
                value = source.get(key)
                if isinstance(value, (str, int)) and str(value).strip():
                    yield key, str(value).strip()


def reference_matches(term, key, value):
    if key in {"sender_address", "from_address", "txid", "tx_hash", "matched_txid"}:
        if not (value.startswith("0x") and term.startswith("0x")):
            return term == value
    return term.casefold() == value.casefold()


def customer_ids(term, profiles, users, orders, transactions, invoices):
    term = term.strip()
    if not term:
        return []
    folded = term.casefold()
    name_term = folded.removeprefix("@")
    found = set()
    for user_id, profile in profiles.items():
        name = " ".join(str(profile.get(key) or "") for key in ("first_name", "last_name"))
        usernames = profile.get("previous_usernames") or ()
        if isinstance(usernames, str):
            usernames = (usernames,)
        names = (profile.get("username"), *usernames)
        if name_term and (any(name_term in str(x or "").lstrip("@").casefold() for x in names)
                          or (not term.startswith("@") and name_term in name.casefold())):
            found.add(user_id)
    if term.isascii() and term.isdigit() and len(term) <= 19:
        number = int(term)
        if number in users or number in profiles:
            found.add(number)
    for items, kind in ((orders, "order"), (transactions, "transaction"), (invoices, "invoice")):
        for record in items:
            if ((kind == "order" and folded.removeprefix("#") == str(record.get("id")))
                    or any(reference_matches(term, key, value) for key, value in references(record))):
                user_id = record.get("user_id")
                if str(user_id).isdigit() and (int(user_id) in users or int(user_id) in profiles):
                    found.add(int(user_id))
    return sorted(found)


def label(profile, fallback):
    name = " ".join(str(profile.get(key) or "") for key in ("first_name", "last_name")).strip()
    username = str(profile.get("username") or "").lstrip("@")
    return name or ("@" + username if username else str(fallback))


def display_refs(record, limit=8):
    return "\n".join(
        f"{escape(key.replace('_', ' ').title())}: <code>{escape(value[:96])}</code>"
        for key, value in list(dict(references(record)).items())[:limit]
    )


def order_evidence(order, transactions, jero_records, money):
    """Return evidence only for full, linked refunds or confirmed delivery."""
    order_id = str(order["id"])
    total = money(order.get("total", 0))
    matches = [
        tx for tx in transactions
        if tx.get("user_id") == order.get("user_id")
        and tx.get("status") == "Completed"
        and tx.get("type") in {"Supplier Order Refund", "Manual Order Refund"}
        and str((tx.get("meta") or {}).get("order_id")) == order_id
        and (tx.get("meta") or {}).get("refund_reference")
        and total > 0 and money(tx.get("amount", 0)) == total
    ]
    evidence = {}
    if len(matches) == 1:
        evidence["refund"] = str(matches[0]["meta"]["refund_reference"])
    if order.get("telegram_delivery_confirmed_at"):
        evidence["delivery"] = f"telegram-order:{order_id}"
    for record in jero_records:
        if (str(record.get("order_id")) == order_id and record.get("user_id") == order.get("user_id")
                and record.get("delivery_sent") is True and record.get("delivered_at")
                and str(order.get("status") or "").casefold() == "completed"
                and record.get("external_order_id")):
            evidence["delivery"] = str(record["external_order_id"])
    return evidence
