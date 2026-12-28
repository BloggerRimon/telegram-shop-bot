"""Append-only Seller API 1 bulk importer. No purchases, supplier writes or background jobs.

Only explicit, reviewable third-party credit-redemption products are auto-eligible.
Unknown, credential-based, account-transfer/trial and high-cost listings remain in the audit.
The preview is read-only; confirming re-fetches and checks the plan and current layout.
"""
from __future__ import annotations

import asyncio
import copy
import csv
import hashlib
import io
import json
import re
import secrets
import time
from collections import Counter
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP

import folder_management
from telegram import InlineKeyboardButton, InlineKeyboardMarkup

PREFIX = "s1bulk:"
PROVIDER = "default"
MAX_AUTO_COST = Decimal("10.00")
TTL = 600
CENT = Decimal("0.01")
TITLE = re.compile(
    r"^(ElevenLabs|MiniMax)\s+Redeem\s+(\d+(?:\.\d+)?[KM])\s+Credits"
    r"(?:\s+(VIBI\.PRO|GENVOICE\.PRO))?$", re.I)
BLOCK = re.compile(
    r"\b(?:aged|stolen|hacked|cracked|bypass|carding|cookies|password|credentials|otp|"
    r"trial|shared account|account transfer|email\s*\|\s*pass|2fa)\b", re.I)
PLATFORMS = {"VIBI.PRO": "Vibi", "GENVOICE.PRO": "GenVoice"}


class ImportError(ValueError):
    """A safe refusal with a concise admin-facing message."""


def _decimal(value):
    try:
        number = Decimal(str(value))
        return number.quantize(CENT, rounding=ROUND_HALF_UP) if number.is_finite() else None
    except (InvalidOperation, ValueError, TypeError):
        return None


def _margin(cost):
    if cost <= Decimal("2.00"):
        return Decimal("0.50")
    if cost < Decimal("3.00"):
        return Decimal("0.75")
    return Decimal("1.00")


def _supplier_description(product):
    for key in ("description", "details", "product_description", "productDescription", "desc", "summary"):
        value = product.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return ""


def _details(group, amount, platform, desc):
    lines = [
        f"{group} {amount} Credits — {platform}",
        "",
        f"🎙️ Create AI voiceovers with {amount} {group} credits on {platform}.",
        "",
        f"📦 Delivery: One {platform} redeem code",
        f"🌐 Platform: {platform} Pro",
        "⚡ Automatic delivery after successful purchase",
    ]
    low = desc.lower()
    if "credit does not expire" in low or "credits do not expire" in low:
        lines.append("📅 Credit validity: No expiry, according to the supplier.")
    lines.extend(["", f"✅ Redeem the code on your own {platform} account and check your updated balance.",
                  f"📌 This is a {platform} credit code, not a direct {group} subscription."])
    if "only be used once" in low or "only be used one time" in low:
        lines.append("Each code can be used once.")
    if "no refunds" in low or "no refund" in low:
        lines.append("No refund after successful activation, per supplier terms.")
    lines.extend(["", "🛡️ For redemption issues, contact Supreme Leader Shop support with your order ID."])
    return "\n".join(lines)


def _layout_fields(layout):
    return {k: layout[k] for k in ("folders", "folder_order", "lists")}


def _existing_ids(shop):
    result = set()
    for key, record in shop.api_product_mappings.items():
        if not isinstance(record, dict):
            continue
        if shop.mapping_provider_id(record) == PROVIDER:
            result.add(str(record.get("api_product_id") or key).strip())
    return result


def _existing_names(shop):
    """Conservative duplicate display/variant checks, including other providers and local listings."""
    def norm(value):
        return re.sub(r"[^a-z0-9]+", "", str(value or "").lower())
    out = set()
    for record in list(shop.api_product_mappings.values()) + list(shop.PRODUCTS.values()):
        if isinstance(record, dict):
            for k in ("name", "custom_name"):
                if record.get(k):
                    out.add(norm(record[k]))
    return out


def _matching_folder(draft, group):
    matches = [cid for cid in draft["folder_order"]
               if draft["folders"][cid]["name"].strip().casefold() == group.casefold()]
    if len(matches) > 1 or (matches and not draft["folders"][matches[0]].get("visible", True)):
        raise ImportError(f"{group}: existing folder is hidden or ambiguous. Review manually.")
    return matches[0] if matches else None


def _base_layout(shop):
    active = folder_management.active_layout(shop)
    draft = folder_management.layout(shop)
    if not active or _layout_fields(active) != _layout_fields(draft):
        raise ImportError("Current published layout and draft differ. Finish or cancel existing draft edits first.")
    if folder_management._active_items(shop, draft["lists"][shop.DEFAULT_CATEGORY_ID]):
        raise ImportError("There are active unassigned products. Review them before importing.")
    folder_management._validate_release(shop, draft)
    return draft


def make_plan(shop, products, reported_total):
    if not isinstance(products, list) or len(products) != int(reported_total):
        raise ImportError("Incomplete supplier catalogue. No import will be offered.")
    if len(products) > 3000:
        raise ImportError("Catalogue too large for a single safe preview.")
    with shop.shop_order_lock:
        draft = _base_layout(shop)
        existing = _existing_ids(shop)
        existing_names = _existing_names(shop)
        fingerprint = folder_management.release_fingerprint(shop, draft)
        rows, candidates = [], []
        ids = Counter(shop._buyer_api_product_id(p) for p in products if isinstance(p, dict))
        seen_variants = set()
        for raw in products:
            if not isinstance(raw, dict):
                rows.append({"id": "", "name": "", "reason": "Invalid listing"})
                continue
            fields = shop.extract_buyer_api_product_fields(raw)
            pid = shop._buyer_api_product_id(raw)
            name = str(fields.get("name") or "").strip()
            desc = _supplier_description(raw)
            cost = _decimal(shop._buyer_api_numeric_value(fields.get("price")))
            stock = shop._buyer_api_numeric_value(fields.get("stock"))
            row = {"id": pid, "name": name, "cost": str(cost) if cost is not None else "",
                   "stock": stock, "reason": ""}
            rows.append(row)
            if not pid or ids[pid] != 1:
                row["reason"] = "Missing or duplicated supplier ID"
                continue
            if pid in existing or shop.seller_api_mapping_key(pid, PROVIDER) in shop.api_product_mappings:
                row["reason"] = "Existing mapping — untouched"
                continue
            if raw.get("_seller_provider_id") not in (None, "", PROVIDER):
                row["reason"] = "Unexpected provider"
                continue
            if cost is None or cost <= 0 or stock is None or stock < 0 or int(stock) != stock:
                row["reason"] = "Missing or invalid cost/stock"
                continue
            if shop._buyer_api_bool_value(fields.get("requires_email")) or shop._buyer_api_bool_value(fields.get("slot_product")):
                row["reason"] = "Requires individual/slot review"
                continue
            if BLOCK.search(name + "\n" + desc):
                row["reason"] = "Account/credential/trial listing — review required"
                continue
            match = TITLE.fullmatch(name)
            if not match or not desc:
                row["reason"] = "Resale authorization and product details need review"
                continue
            group = "ElevenLabs" if match.group(1).lower() == "elevenlabs" else "MiniMax"
            amount = match.group(2).upper()
            platform_key = (match.group(3) or "").upper()
            mentioned = [key for key in PLATFORMS if key.lower() in desc.lower()]
            if not platform_key and len(mentioned) == 1:
                platform_key = mentioned[0]
            if platform_key not in PLATFORMS or platform_key not in mentioned:
                row["reason"] = "Redeem platform not confirmed in supplier details"
                continue
            if cost > MAX_AUTO_COST:
                row["reason"] = "Market-price review required above $10"
                continue
            platform = PLATFORMS[platform_key]
            custom_name = f"{group} {amount} Credits • {platform}"
            variant = (group, amount, platform)
            norm = lambda value: re.sub(r"[^a-z0-9]+", "", value.lower())
            if variant in seen_variants or norm(custom_name) in existing_names or norm(name) in existing_names:
                row["reason"] = "Duplicate product/variant — review required"
                continue
            # Existing standard names can omit platform; avoid adding hidden duplicates.
            if norm(f"{group} Redeem {amount} Credits") in existing_names or norm(f"{group} {amount} Credits") in existing_names:
                row["reason"] = "Existing similar variant — review required"
                continue
            try:
                cid = _matching_folder(draft, group)
            except ImportError as exc:
                row["reason"] = str(exc)
                continue
            margin = _margin(cost)
            price = cost + margin
            entry = {"id": pid, "source_name": name, "group": group, "name": custom_name,
                     "cost": str(cost), "margin": str(margin), "price": str(price),
                     "details": _details(group, amount, platform, desc), "folder": cid}
            seen_variants.add(variant)
            row.update({"reason": "Eligible", "price": str(price), "group": group})
            candidates.append((entry, copy.deepcopy(raw)))
        # Include prices and terms, but not dynamic stock in the stale-plan check.
        entries = sorted((e for e, _ in candidates), key=lambda e: e["id"])
        digest = hashlib.sha256(json.dumps([fingerprint, entries], sort_keys=True,
                                              ensure_ascii=False).encode()).hexdigest()
        return {"fingerprint": fingerprint, "digest": digest, "rows": rows,
                "candidates": candidates, "total": len(products)}


def _icon(shop, draft, entry):
    target = draft["folders"].get(entry["folder"]) or {}
    custom = str(target.get("icon_custom_emoji_id") or "")
    icon = str(target.get("icon") or "🎙️")
    if custom.isdigit():
        return icon, custom
    # Reuse a custom emoji the admin already saved on a newly approved MiniMax mapping.
    for mapping in shop.api_product_mappings.values():
        if (shop.mapping_provider_id(mapping) == PROVIDER
                and str(mapping.get("custom_name") or "").startswith("MiniMax ")):
            custom = str(mapping.get("icon_custom_emoji_id") or "")
            if custom.isdigit():
                return str(mapping.get("icon") or "☑️"), custom
    raise ImportError("No approved custom emoji is saved. Save one on a MiniMax product first.")


def _rich_details(details, icon, custom):
    text = icon + " " + details
    units = len(icon.encode("utf-16-le")) // 2
    return {"text": text, "entities": [{"type": "custom_emoji", "offset": 0,
                                            "length": units, "custom_emoji_id": custom}]}


def apply_plan(shop, plan, preview_digest):
    """Append-only transaction using the same locks and strict save as folder publication."""
    if plan["digest"] != preview_digest:
        raise ImportError("Supplier catalogue, price or layout changed. Create a fresh preview.")
    with shop.topup_credit_lock, shop.shop_order_lock:
        draft = _base_layout(shop)
        if folder_management.release_fingerprint(shop, draft) != plan["fingerprint"]:
            raise ImportError("Current layout changed. Create a fresh preview.")
        if not plan["candidates"]:
            raise ImportError("No eligible new product to import.")
        old_mappings = copy.deepcopy(shop.api_product_mappings)
        old_order = list(shop.shop_order)
        old_draft = copy.deepcopy(shop.folder_design_draft)
        old_live = copy.deepcopy(shop.folder_design_live)
        root = shop.DEFAULT_CATEGORY_ID
        new_items = []
        try:
            known = _existing_ids(shop)
            for entry, raw in plan["candidates"]:
                pid = entry["id"]
                key = shop.seller_api_mapping_key(pid, PROVIDER)
                if pid in known or key in shop.api_product_mappings:
                    raise ImportError("An existing mapping appeared. No import applied.")
                if shop._buyer_api_product_id(raw) != pid:
                    raise ImportError("Supplier listing identity changed.")
                icon, custom = _icon(shop, draft, entry)
                cid = _matching_folder(draft, entry["group"])
                if cid is None:
                    cid = "catdraft_" + secrets.token_hex(8)
                    while cid in draft["folders"] or cid in shop.CATEGORIES:
                        cid = "catdraft_" + secrets.token_hex(8)
                    draft["folders"][cid] = {"name": entry["group"], "icon": icon, "visible": True,
                                             "icon_custom_emoji_id": custom}
                    draft["folder_order"].append(cid)
                    draft["lists"][cid] = []
                mapping = shop._update_api_product_mapping_unlocked(
                    raw, PROVIDER, enabled=True, category_id=root, custom_name=entry["name"],
                    details=entry["details"], details_rich=_rich_details(entry["details"], icon, custom),
                    icon=icon, icon_custom_emoji_id=custom, pricing_mode="fixed_profit",
                    fixed_profit=float(Decimal(entry["margin"])), selling_price=float(Decimal(entry["price"])),
                    seller_missing=False,
                )
                calc = shop.recalculate_api_mapping_selling_price(mapping)
                if not calc.get("applied") or _decimal(mapping.get("selling_price")) != Decimal(entry["price"]):
                    raise ImportError("New mapping price failed validation.")
                if shop.api_shop_mapping_enable_errors(key, mapping):
                    raise ImportError("New mapping could not be enabled.")
                item = shop.api_product_shop_order_item(pid, PROVIDER)
                draft["lists"][cid].append(item)
                new_items.append(item)
                known.add(pid)
            # Strict full-layout check: every canonical identity exactly once.
            folder_management._validate_release(shop, draft)
            # Never permit any existing mapping or order entry to be rewritten.
            if any(shop.api_product_mappings.get(k) != v for k, v in old_mappings.items()):
                raise ImportError("Existing mapping invariant failed.")
            if shop.shop_order[:len(old_order)] != old_order:
                raise ImportError("Existing shop order invariant failed.")
            draft["revision"] += 1
            draft["base_signature"] = folder_management.signature(folder_management.live_layout(shop))
            shop.folder_design_draft.clear()
            shop.folder_design_draft.update(copy.deepcopy(draft))
            shop.folder_design_live.clear()
            shop.folder_design_live.update({"schema": folder_management.SCHEMA,
                                           "release_id": secrets.token_hex(12), "layout": copy.deepcopy(draft)})
            shop.save_bot_state_strict()
        except Exception:
            shop.api_product_mappings.clear()
            shop.api_product_mappings.update(old_mappings)
            shop.shop_order[:] = old_order
            shop.folder_design_draft.clear()
            shop.folder_design_draft.update(old_draft)
            shop.folder_design_live.clear()
            shop.folder_design_live.update(old_live)
            raise
        return len(new_items)


def _authorized(shop, update):
    user = getattr(update, "effective_user", None)
    return bool(user and shop.private_customer_admin(update)
                and shop.user_mode.get(user.id) == "admin"
                and shop.selected_seller_api_provider_id(user.id) == PROVIDER)


def _keyboard(rows):
    return InlineKeyboardMarkup([[InlineKeyboardButton(label, callback_data=data) for label, data in row]
                                 for row in rows])


def _panel(plan, nonce):
    counts = Counter(r["reason"] for r in plan["rows"])
    entries = [e for e, _ in plan["candidates"]]
    lines = ["SELLER 1 — BULK IMPORT PREVIEW",
             f"Catalogue: {plan['total']} • Eligible new: {len(entries)}",
             f"Existing skipped: {counts['Existing mapping — untouched']}",
             f"Other held for review: {plan['total'] - len(entries) - counts['Existing mapping — untouched']}",
             "", "Only reviewed-type credit codes are eligible automatically. No purchases or supplier changes.",
             "", "New products:"]
    for e in entries[:20]:
        lines.append(f"{e['name']} — ${e['price']} (profit ${e['margin']})")
    if len(entries) > 20:
        lines.append(f"… plus {len(entries) - 20}; see audit.")
    lines.extend(["", "Confirm appends ONLY these new products to their brand folders and publishes them.",
                  "Existing mappings, positions and other data are untouched. Preview expires after 10 minutes."])
    rows = [[("📄 Download full catalogue audit", PREFIX + "audit:" + nonce)]]
    if entries:
        rows.append([("✅ Confirm append & publish", PREFIX + "confirm:" + nonce)])
    rows.extend([[("🔄 Fresh preview", PREFIX + "preview")],
                 [("⬅️ Back", "seller_api_browser_back")]])
    return "\n".join(lines), _keyboard(rows)


def _audit_csv(plan):
    output = io.StringIO()
    writer = csv.DictWriter(output, fieldnames=["id", "name", "cost", "stock", "reason", "price", "group"])
    writer.writeheader()
    for row in plan["rows"]:
        # Spreadsheet formula-injection protection for supplier fields.
        writer.writerow({k: "'" + v if isinstance(v, str) and v[:1] in ("=", "+", "-", "@", "\t", "\r") else v
                         for k, v in row.items()})
    f = io.BytesIO(output.getvalue().encode("utf-8-sig"))
    f.name = "seller1_catalogue_audit.csv"
    return f


async def callback(shop, update, context):
    query = update.callback_query
    if not _authorized(shop, update):
        await query.answer("Admin-only Seller 1 action.", show_alert=True)
        return
    uid = update.effective_user.id
    await query.answer()
    action = str(query.data)[len(PREFIX):]
    temp = shop.admin_temp.setdefault(uid, {})
    try:
        if action == "preview":
            temp.pop("seller1_bulk", None)
            raw, total = await asyncio.to_thread(shop.fetch_buyer_api_products, PROVIDER)
            plan = make_plan(shop, raw, total)
            nonce = secrets.token_hex(8)
            temp["seller1_bulk"] = {"nonce": nonce, "created": time.monotonic(), "plan": plan}
            text, keyboard = _panel(plan, nonce)
            await query.message.reply_text(text, reply_markup=keyboard)
            return
        command, _, nonce = action.partition(":")
        session = temp.get("seller1_bulk")
        if not session or not secrets.compare_digest(str(session["nonce"]), nonce) or time.monotonic() - session["created"] > TTL:
            raise ImportError("Preview expired. Create a fresh one.")
        if command == "audit":
            await query.message.reply_document(document=_audit_csv(session["plan"]),
                                               caption="Full Seller 1 audit; held items remain unpublished.")
            return
        if command != "confirm":
            raise ImportError("Unknown import action.")
        # Consume before any await to prevent double confirmation/replay.
        temp.pop("seller1_bulk", None)
        raw, total = await asyncio.to_thread(shop.fetch_buyer_api_products, PROVIDER)
        if not _authorized(shop, update):
            raise ImportError("Admin session changed.")
        new_plan = make_plan(shop, raw, total)
        count = apply_plan(shop, new_plan, session["plan"]["digest"])
        await query.message.reply_text(
            f"✅ Published {count} new Seller 1 products. Existing products unchanged.",
            reply_markup=_keyboard([[("🔄 Fresh preview", PREFIX + "preview")],
                                    [("⬅️ Back", "seller_api_browser_back")]]))
    except ImportError as exc:
        await query.message.reply_text(f"Import stopped: {exc}",
                                       reply_markup=_keyboard([[("🔄 Fresh preview", PREFIX + "preview")]]))
    except Exception as exc:
        # Never leak provider credentials or raw exceptions to Telegram.
        print(f"Seller 1 bulk import stopped: {type(exc).__name__}", flush=True)
        await query.message.reply_text("Import stopped. No success was confirmed; create a new preview to verify state.",
                                       reply_markup=_keyboard([[("🔄 Fresh preview", PREFIX + "preview")]]))
