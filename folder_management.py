"""Draft and published catalog layout overlays; never modify product or checkout records.

Publication is explicit, persistent and reversible. The same renderer powers
admin preview and customer navigation; prices, stock and purchase eligibility
come from the existing canonical catalog.
"""
from __future__ import annotations

import copy
import hashlib
import json
import secrets
import unicodedata
from html import escape

from telegram import InlineKeyboardButton, InlineKeyboardMarkup
from telegram.error import TelegramError

PREFIX = "fd:"
LIVE_PREFIX = "fl:"
SCHEMA = 1
PAGE_SIZE = 10
PREVIEW_SIZE = 24
PACKAGE_SIZE = 15
BUTTON_SIZES = {"auto": "Auto", "small": "Small", "medium": "Medium", "full": "Full Width"}
BUTTON_COLUMNS = {"auto": 3, "small": 3, "medium": 2, "full": 1}
NAV_LABELS = {
    "📦 Products", "📥 Stock", "🗂 Categories", "🎟 Promo Admin", "📦 Orders Admin",
    "💳 Deposits Admin", "👤 Users Admin", "💰 User Balance", "🔔 Notify Requests",
    "👑 Gold VIP", "⚡ Flash Deal", "👥 User Details", "📊 Analytics",
    "📊 Sales Reports", "🎨 Dashboard Emojis", "🔌 Seller APIs", "🔌 Seller API",
    "📢 Broadcast", "🚪 Exit Admin",
}


class DraftError(ValueError):
    pass


def token(value):
    return hashlib.sha256(str(value).encode("utf-8")).hexdigest()[:16]


def short(value, limit=60):
    text = str(value)
    return text if len(text) <= limit else text[:limit - 1] + "…"


def button(label, action, *parts):
    data = PREFIX + ":".join([action, *map(str, parts)])
    if len(data.encode("utf-8")) > 64:
        raise DraftError("Button data is too long.")
    return InlineKeyboardButton(short(label), callback_data=data)


def markup(rows):
    return InlineKeyboardMarkup(rows)


def _folder(shop, record):
    result = {
        "name": str(record.get("name") or "Folder")[:60],
        "icon": shop._category_normal_icon_text(record),
        "visible": bool(record.get("visible", True)),
    }
    custom = shop._category_custom_emoji_id(record)
    if custom:
        result["icon_custom_emoji_id"] = custom
    return result


def live_layout(shop):
    """Read the existing canonical order without modifying it."""
    root = shop.DEFAULT_CATEGORY_ID
    with shop.shop_order_lock:
        folders = {}
        order = []
        lists = {root: []}
        items = shop.configured_shop_order_items()
        for item in items:
            if item.startswith("category:"):
                cid = item.split(":", 1)[1]
                if cid == root or cid not in shop.CATEGORIES or cid in folders:
                    continue
                folders[cid] = _folder(shop, shop.CATEGORIES[cid])
                order.append(cid)
                lists[cid] = []
        for item in items:
            if item.startswith(("product:", "api_product:")):
                info = shop.store_position_record(item)
                if not info:
                    continue
                cid = info.get("category_id")
                lists[cid if cid in lists else root].append(item)
        return {"folders": folders, "folder_order": order, "lists": lists}


def signature(live):
    # Excludes stock/price/credentials: those are dynamic, not layout changes.
    raw = json.dumps(live, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _new_draft(live):
    return {**copy.deepcopy(live), "schema": SCHEMA, "revision": 0,
            "base_signature": signature(live), "removed_folders": []}


def restore(value):
    """Accept only a structurally valid v1 layout; never import product records."""
    if not isinstance(value, dict) or not value:
        return {}
    if value.get("schema") != SCHEMA:
        return {}
    if not isinstance(value.get("folders"), dict) or not isinstance(value.get("lists"), dict):
        return {}
    folders = {}
    for cid, info in value["folders"].items():
        if not isinstance(cid, str) or not isinstance(info, dict):
            continue
        name = str(info.get("name") or "").strip()[:60]
        if not name:
            continue
        folder = {"name": name, "icon": str(info.get("icon") or "📁")[:32],
                  "visible": bool(info.get("visible", True))}
        custom = str(info.get("icon_custom_emoji_id") or "")
        if custom and custom.isdigit():
            folder["icon_custom_emoji_id"] = custom
        size = info.get("button_size")
        if isinstance(size, str) and size in BUTTON_SIZES and size != "auto":
            folder["button_size"] = size
        folders[cid] = folder
    order = []
    for cid in value.get("folder_order", []) if isinstance(value.get("folder_order"), list) else []:
        if isinstance(cid, str) and cid in folders and cid not in order:
            order.append(cid)
    order.extend(cid for cid in folders if cid not in order)
    lists = {}
    for cid, items in value["lists"].items():
        if not isinstance(cid, str) or not isinstance(items, list):
            continue
        lists[cid] = [i for i in items if isinstance(i, str) and i.startswith(("product:", "api_product:"))]
    try:
        revision = max(0, int(value.get("revision", 0)))
    except (ValueError, TypeError):
        revision = 0
    removed = value.get("removed_folders", [])
    return {"schema": SCHEMA, "revision": revision, "folders": folders,
            "folder_order": order, "lists": lists,
            "removed_folders": [x for x in removed if isinstance(x, str)] if isinstance(removed, list) else [],
            "base_signature": str(value.get("base_signature") or "")}


def _reconcile(shop, draft, live, *, import_new_folders=True):
    """Project current identities into the draft, preserving explicit changes."""
    root = shop.DEFAULT_CATEGORY_ID
    folders = draft["folders"]
    folders.pop(root, None)
    draft["folder_order"] = [cid for cid in draft["folder_order"] if cid in folders]
    for cid in live["folder_order"]:
        if import_new_folders and cid not in folders and cid not in draft["removed_folders"]:
            folders[cid] = copy.deepcopy(live["folders"][cid])
            draft["folder_order"].append(cid)
    valid_lists = [root, *draft["folder_order"]]
    live_ids = {item for items in live["lists"].values() for item in items}
    seen = set()
    result = {cid: [] for cid in valid_lists}
    # Existing draft membership/order is authoritative; deleted items disappear.
    for cid in valid_lists:
        for item in draft["lists"].get(cid, []):
            if item in live_ids and item not in seen:
                result[cid].append(item)
                seen.add(item)
    # New catalog records appear in their current category, or Uncategorized.
    for cid, items in live["lists"].items():
        dest = cid if cid in result else root
        for item in items:
            if item not in seen:
                result[dest].append(item)
                seen.add(item)
    draft["lists"] = result
    return draft


def restore_published(value):
    if not isinstance(value, dict) or value.get("schema") != SCHEMA:
        return {}
    release = value.get("release_id")
    saved = restore(value.get("layout"))
    if not isinstance(release, str) or not release or not saved:
        return {}
    return {"schema": SCHEMA, "release_id": release, "layout": saved}


def active_layout(shop):
    """None means the legacy customer menu; no implicit activation on upgrade."""
    with shop.shop_order_lock:
        published = restore_published(shop.folder_design_live)
        if not published:
            return None
        return _active_draft(shop, _reconcile(shop, published["layout"], live_layout(shop), import_new_folders=False))


def layout(shop):
    with shop.shop_order_lock:
        live = live_layout(shop)
        saved = restore(shop.folder_design_draft)
        draft = _reconcile(shop, saved or active_layout(shop) or _new_draft(live), live)
        return _active_draft(shop, draft)


def _active_draft(shop, draft):
    """Keep paused references in the private root, not in service folders.

    This projects current visibility without modifying original products or
    supplier mappings. Stock is intentionally not a visibility criterion.
    """
    root = shop.DEFAULT_CATEGORY_ID
    for cid in draft["folder_order"]:
        listed = draft["lists"][cid]
        active = _active_items(shop, listed)
        active_set = set(active)
        draft["lists"][root].extend(item for item in listed if item not in active_set)
        draft["lists"][cid] = active
    return draft


def release_fingerprint(shop, draft=None):
    # A confirmation expires on layout/catalog change, not ordinary price or
    # stock updates. Include the active release so old confirmations cannot
    # revert a later release accidentally.
    with shop.shop_order_lock:
        d = draft if draft is not None else layout(shop)
        return signature({"draft": d, "legacy": live_layout(shop),
                          "enabled": sorted(_active_items(shop, [i for items in d["lists"].values() for i in items])),
                          "published": shop.folder_design_live})[:24]


def _validate_release(shop, draft):
    root = shop.DEFAULT_CATEGORY_ID
    order = draft["folder_order"]
    if len(order) != len(set(order)) or set(order) != set(draft["folders"]):
        raise DraftError("Folder order is invalid. Review the draft again.")
    if any(f["name"].strip().casefold() in {"uncategorized", "uncategorized products", "unassigned", "unassigned products"} for f in draft["folders"].values()):
        raise DraftError("Rename generic unassigned/uncategorized folders to their brand or service name before publishing.")
    if set(draft["lists"]) != {root, *order}:
        raise DraftError("Folder assignments are invalid. Review the draft again.")
    assigned = [i for items in draft["lists"].values() for i in items]
    expected = {i for items in live_layout(shop)["lists"].values() for i in items}
    if len(assigned) != len(set(assigned)) or set(assigned) != expected:
        raise DraftError("Product assignments changed. Review the draft again.")
    enabled = set(_active_items(shop, expected))
    pending = enabled.intersection(draft["lists"][root])
    if pending:
        raise DraftError(f"{len(pending)} active product(s) still need a folder. Assign every active local and API product before publishing.")
    exposed = {item for cid in order if draft["folders"][cid]["visible"] for item in draft["lists"][cid]}
    if enabled and not enabled.intersection(exposed):
        raise DraftError("All available products would be hidden. Keep a populated folder visible.")


def _change_release(shop, fingerprint, *, revert=False):
    # Same lock ordering as existing strict persistence: wallet/state-write
    # lock, then shop-order lock. No checkout/stock/payment field is modified.
    with shop.topup_credit_lock, shop.shop_order_lock:
        d = layout(shop)
        if release_fingerprint(shop, d) != fingerprint:
            raise DraftError("Catalog or draft changed. Review and confirm again.")
        if revert and not shop.folder_design_live:
            raise DraftError("The original design is already live.")
        if not revert:
            _validate_release(shop, d)
        old_draft = copy.deepcopy(shop.folder_design_draft)
        old_release = copy.deepcopy(shop.folder_design_live)
        d["revision"] += 1
        d["base_signature"] = signature(live_layout(shop))
        replacement = {} if revert else {
            "schema": SCHEMA, "release_id": secrets.token_hex(12),
            "layout": copy.deepcopy(d),
        }
        shop.folder_design_draft.clear()
        shop.folder_design_draft.update(copy.deepcopy(d))
        shop.folder_design_live.clear()
        shop.folder_design_live.update(replacement)
        try:
            shop.save_bot_state_strict()
        except Exception as exc:
            shop.folder_design_draft.clear()
            shop.folder_design_draft.update(old_draft)
            shop.folder_design_live.clear()
            shop.folder_design_live.update(old_release)
            print(f"Folder design release save failed: {type(exc).__name__}")
            raise DraftError("Could not confirm the design save. Previous in-memory design restored; please retry.") from exc


def publish(shop, fingerprint):
    _change_release(shop, fingerprint)


def revert_to_legacy(shop, fingerprint):
    _change_release(shop, fingerprint, revert=True)


def _persist(shop, replacement):
    """Persist immediately; a failed database/file write is not reported as saved."""
    with shop.shop_order_lock:
        previous = copy.deepcopy(shop.folder_design_draft)
        shop.folder_design_draft.clear()
        shop.folder_design_draft.update(copy.deepcopy(replacement))
    try:
        shop.save_bot_state_strict()
    except Exception as exc:
        with shop.shop_order_lock:
            shop.folder_design_draft.clear()
            shop.folder_design_draft.update(previous)
        print(f"Folder draft save failed: {type(exc).__name__}")
        raise DraftError("Could not confirm the draft save. The in-memory draft was restored; please retry.") from exc


def mutate(shop, operation, expected_revision=None):
    with shop.shop_order_lock:
        draft = layout(shop)
        if expected_revision is not None and draft["revision"] != expected_revision:
            raise DraftError("The draft has changed. Open this action again.")
        result = operation(draft)
        draft["revision"] += 1
    # Do not hold shop_order_lock while taking the bot's persistence lock.
    _persist(shop, draft)
    return result


def _validate_name(draft, name, skip=None):
    name = str(name or "").strip()
    if not 1 <= len(name) <= 60 or any(ord(c) < 32 for c in name):
        raise DraftError("Send a folder name between 1 and 60 characters on one line.")
    if name.casefold() in {"uncategorized", "uncategorized products", "unassigned", "unassigned products"}:
        raise DraftError("Choose a brand or service name. The unassigned list is admin-only.")
    if any(cid != skip and f["name"].casefold() == name.casefold()
           for cid, f in draft["folders"].items()):
        raise DraftError("A folder with this name already exists.")
    return name


def create_folder(shop, name, icon, custom_id=None):
    def op(draft):
        clean = _validate_name(draft, name)
        cid = "catdraft_" + secrets.token_hex(8)
        while cid in draft["folders"] or cid in shop.CATEGORIES:
            cid = "catdraft_" + secrets.token_hex(8)
        record = {"name": clean, "icon": icon, "visible": True}
        if custom_id:
            record["icon_custom_emoji_id"] = str(custom_id)
        draft["folders"][cid] = record
        draft["folder_order"].append(cid)
        draft["lists"][cid] = []
        return cid
    return mutate(shop, op)


def edit_folder(shop, cid, **changes):
    def op(draft):
        f = draft["folders"].get(cid)
        if not f:
            raise DraftError("Folder not found.")
        if "name" in changes:
            f["name"] = _validate_name(draft, changes["name"], skip=cid)
        if "icon" in changes:
            f["icon"] = changes["icon"]
            if changes.get("icon_custom_emoji_id"):
                f["icon_custom_emoji_id"] = str(changes["icon_custom_emoji_id"])
            else:
                f.pop("icon_custom_emoji_id", None)
        if "visible" in changes:
            f["visible"] = bool(changes["visible"])
    mutate(shop, op)


def _emoji_fields(shop, folder):
    return (shop._category_normal_icon_text(folder), shop._category_custom_emoji_id(folder) or "")


def _emoji_release(shop, draft, cid):
    """Return the stored live snapshot only for an existing published folder."""
    release = restore_published(shop.folder_design_live)
    if (not release or cid not in release["layout"]["folders"]
            or cid not in draft["folders"]):
        return None
    return release


def apply_folder_emoji(shop, cid, expected_revision, expected_release):
    """Apply only the icon fields of one existing folder; never publish other draft edits."""
    with shop.topup_credit_lock, shop.shop_order_lock:
        d = layout(shop)
        release = _emoji_release(shop, d, cid)
        if (not release or d["revision"] != expected_revision
                or token(release["release_id"]) != expected_release):
            raise DraftError("The draft or live design changed. Open Edit Emoji again.")
        live_folder = release["layout"]["folders"][cid]
        icon, custom = _emoji_fields(shop, d["folders"][cid])
        if _emoji_fields(shop, live_folder) == (icon, custom):
            return
        # Use the original saved snapshot, not a reconciled layout: no
        # membership, order, name or visibility change can slip into this save.
        old = copy.deepcopy(shop.folder_design_live)
        replacement = copy.deepcopy(old)
        saved_folder = replacement["layout"]["folders"][cid]
        saved_folder["icon"] = icon
        if custom:
            saved_folder["icon_custom_emoji_id"] = custom
        else:
            saved_folder.pop("icon_custom_emoji_id", None)
        replacement["release_id"] = secrets.token_hex(12)
        shop.folder_design_live.clear()
        shop.folder_design_live.update(replacement)
        try:
            shop.save_bot_state_strict()
        except Exception as exc:
            shop.folder_design_live.clear()
            shop.folder_design_live.update(old)
            raise DraftError("Could not save the live emoji. Previous emoji restored; please retry.") from exc


def _button_size(folder):
    size = folder.get("button_size", "auto")
    return size if isinstance(size, str) and size in BUTTON_SIZES else "auto"


def _set_button_size(folder, size):
    if size == "auto":
        folder.pop("button_size", None)
    else:
        folder["button_size"] = size


def set_folder_button_size(shop, cid, size, expected_revision, expected_release):
    """Save only one folder's size, in both draft and existing live snapshot."""
    if size not in BUTTON_SIZES:
        raise DraftError("Invalid button size.")
    with shop.topup_credit_lock, shop.shop_order_lock:
        d = layout(shop)
        published = restore_published(shop.folder_design_live)
        release_token = token(published["release_id"]) if published else "-"
        if (cid not in d["folders"] or d["revision"] != expected_revision
                or release_token != expected_release):
            raise DraftError("The draft or live design changed. Open Button Size again.")
        live_folder = published["layout"]["folders"].get(cid) if published else None
        live = live_folder is not None
        if _button_size(d["folders"][cid]) == size and (not live or _button_size(live_folder) == size):
            return live
        old_draft = copy.deepcopy(shop.folder_design_draft)
        old_live = copy.deepcopy(shop.folder_design_live)
        # Preserve all raw saved assignments and metadata; only fall back to the
        # reconciled draft when there is no saved draft or this is a new legacy folder.
        raw = restore(old_draft)
        new_draft = copy.deepcopy(old_draft if raw and cid in raw["folders"] else d)
        _set_button_size(new_draft["folders"][cid], size)
        new_draft["revision"] = d["revision"] + 1
        new_live = copy.deepcopy(old_live)
        if live:
            _set_button_size(new_live["layout"]["folders"][cid], size)
            new_live["release_id"] = secrets.token_hex(12)
        shop.folder_design_draft.clear()
        shop.folder_design_draft.update(new_draft)
        if live:
            shop.folder_design_live.clear()
            shop.folder_design_live.update(new_live)
        try:
            shop.save_bot_state_strict()
        except Exception as exc:
            shop.folder_design_draft.clear()
            shop.folder_design_draft.update(old_draft)
            shop.folder_design_live.clear()
            shop.folder_design_live.update(old_live)
            raise DraftError("Could not save button size. Previous size restored; please retry.") from exc
        return live


def move_products(shop, cid, selected, *, remove=False, expected_revision=None):
    selected = set(selected)
    root = shop.DEFAULT_CATEGORY_ID
    def op(draft):
        lists = draft["lists"]
        if cid not in lists or (remove and cid == root):
            raise DraftError("Folder not found.")
        if not selected:
            raise DraftError("Select at least one product first.")
        eligible = set(lists[cid]) if remove else {
            item for key, items in lists.items() if key != cid for item in items
        }
        if not remove:
            eligible = set(_active_items(shop, eligible))
        if not selected <= eligible:
            raise DraftError("Some selected products changed or are paused. Open the selection again.")
        dest = root if remove else cid
        ordered = [item for items in lists.values() for item in items if item in selected]
        for key in lists:
            lists[key] = [item for item in lists[key] if item not in selected]
        lists[dest].extend(ordered)
        return len(ordered)
    return mutate(shop, op, expected_revision)


def _move(sequence, value, position):
    if value not in sequence or not 1 <= position <= len(sequence):
        raise DraftError(f"Enter a position from 1 to {len(sequence)}.")
    sequence.remove(value)
    sequence.insert(position - 1, value)


def move_folder(shop, cid, position):
    mutate(shop, lambda d: _move(d["folder_order"], cid, position))


def move_product(shop, cid, item, position):
    def op(d):
        if cid not in d["lists"]:
            raise DraftError("Folder not found.")
        _move(d["lists"][cid], item, position)
    mutate(shop, op)


def delete_folder(shop, cid, expected_revision=None):
    def op(draft):
        if cid not in draft["folders"]:
            raise DraftError("Folder not found.")
        items = draft["lists"].pop(cid, [])
        draft["lists"][shop.DEFAULT_CATEGORY_ID].extend(items)
        draft["folder_order"].remove(cid)
        del draft["folders"][cid]
        if cid not in draft["removed_folders"]:
            draft["removed_folders"].append(cid)
        return len(items)
    return mutate(shop, op, expected_revision)


def reset_draft(shop, expected_revision):
    old = layout(shop)
    if old["revision"] != expected_revision:
        raise DraftError("The draft has changed. Confirm again.")
    fresh = _active_draft(shop, active_layout(shop) or _new_draft(live_layout(shop)))
    fresh["base_signature"] = signature(live_layout(shop))
    # Keep revisions monotonic even after reset, invalidating old confirmations.
    fresh["revision"] = old["revision"] + 1
    _persist(shop, fresh)


def _folder_name(shop, draft, cid):
    return "Unassigned" if cid == shop.DEFAULT_CATEGORY_ID else draft["folders"][cid]["name"]


def _folder_id(shop, draft, key):
    return next((cid for cid in draft["lists"] if token(cid) == key), None)


def _item_id(items, key):
    return next((item for item in items if token(item) == key), None)


def _item_info(shop, item):
    return shop.store_position_record(item)


def _active_items(shop, items):
    # Same visibility predicates as the original local/API customer catalog.
    # Active out-of-stock products remain eligible.
    return [item for item in items if (_item_info(shop, item) or {}).get("enabled")]


def _item_name(shop, item):
    info = _item_info(shop, item)
    return info["name"] if info else "Unavailable product"


def _page(items, page, limit=PAGE_SIZE):
    pages = max(1, (len(items) + limit - 1) // limit)
    try:
        page = max(0, min(int(page), pages - 1))
    except (TypeError, ValueError):
        page = 0
    return page, pages, items[page * limit:(page + 1) * limit]


def _nav(action, page, pages, *args):
    if pages <= 1:
        return []
    row = []
    if page:
        row.append(button("⬅ Prev", action, *args, page - 1))
    row.append(button(f"{page + 1}/{pages}", "noop"))
    if page + 1 < pages:
        row.append(button("Next ➡", action, *args, page + 1))
    return [row]


def home(shop):
    draft = layout(shop)
    root = shop.DEFAULT_CATEGORY_ID
    active = active_layout(shop)
    dirty = "Saved draft" if shop.folder_design_draft else "Not edited yet"
    if active and signature({k: draft[k] for k in ("folders", "folder_order", "lists")}) == signature({k: active[k] for k in ("folders", "folder_order", "lists")}):
        dirty = "Draft matches published design"
    if draft["base_signature"] != signature(live_layout(shop)):
        dirty += "\n⚠️ Live catalog layout changed; review before publishing."
    live_status = "New folder design" if active else "Original design"
    all_items = [i for items in draft["lists"].values() for i in items]
    enabled = _active_items(shop, all_items)
    pending = _active_items(shop, draft["lists"][root])
    text = ("🗂 <b>FOLDER MANAGEMENT</b>\n\n"
            f"Live: <b>{live_status}</b>\n{dirty}\nFolders: <b>{len(draft['folder_order'])}</b>\n"
            f"Active products: <b>{len(enabled)}</b>\n"
            f"Unassigned: <b>{len(pending)}</b>\n"
            f"Inactive (admin only): <b>{len(all_items)-len(enabled)}</b>\n\n"
            "Stock out / Notify products stay in their folders. Paused products are admin-only. Draft edits do not affect customers until you publish.")
    unpublished = _active_items(shop, active["lists"][root]) if active else []
    if unpublished:
        text += f"\n⚠️ {len(unpublished)} product(s) are not yet listed in the new customer design. Assign and publish them."
    release = restore_published(shop.folder_design_live)
    if release:
        published_folders = release["layout"]["folders"]
        pending_emojis = [draft["folders"][cid]["name"] for cid in draft["folder_order"]
                          if cid in published_folders and
                          _emoji_fields(shop, draft["folders"][cid]) != _emoji_fields(shop, published_folders[cid])]
        if pending_emojis:
            text += "\n🎨 Emoji changes pending: " + ", ".join(escape(name) for name in pending_emojis)
    rows = [
        [button("➕ Create Folder", "create")],
        [button("📂 Manage Folders", "folders", 0), button("↕ Reorder Folders", "positions", 0)],
        [button("📦 Unassigned Products", "products", token(root), 0)],
        [button("👁 Preview Customer Menu", "preview", 0)],
        [button("✅ Publish New Design", "publish")],
        [button("↩ Reset Draft", "reset")],
    ]
    if active:
        rows.append([button("↩ Restore Original Design", "revert")])
    rows.append([button("⬅ Categories (legacy)", "legacy")])
    return text, markup(rows)


def release_panel(shop, d, nonce, *, revert=False):
    if revert:
        return ("↩ <b>RESTORE ORIGINAL DESIGN?</b>\n\n"
                "Customers will see the original catalog layout again. Your draft, products, stock and orders remain intact.",
                markup([[button("✅ Confirm Restore", "releaseyes", nonce)], [button("⬅ Cancel", "home")]]))
    root = shop.DEFAULT_CATEGORY_ID
    visible = _visible_folder_ids(d)
    hidden = [cid for cid in d["folder_order"] if not d["folders"][cid]["visible"]]
    hidden_products = sum(len(_active_items(shop, d["lists"][cid])) for cid in hidden)
    all_items = [i for items in d["lists"].values() for i in items]
    enabled = _active_items(shop, all_items)
    pending = len(_active_items(shop, d["lists"][root]))
    text = ("✅ <b>PUBLISH NEW DESIGN?</b>\n\n"
            f"Visible folders: {len(visible)}\nHidden folders: {len(hidden)} ({hidden_products} active products)\n"
            f"Unassigned active products: {pending}\n"
            f"Total active products: {len(enabled)}\n"
            f"Inactive (admin only): {len(all_items)-len(enabled)}\n\n"
            "Customers will see the draft layout. Prices, stock, product IDs, payments and orders stay unchanged. "
            "Disabled products stay unavailable. Hidden folders are removed from browsing, not from existing orders or direct product links.")
    if d["base_signature"] != signature(live_layout(shop)):
        text += "\n\n⚠️ Original layout changed since draft creation. This publishes the current reconciled draft, not the original category positions."
    return text, markup([[button("✅ Confirm Publish", "releaseyes", nonce)],
                        [button("👁 Review Preview", "preview", 0)], [button("⬅ Cancel", "home")]])


def folders_panel(shop, draft, page, reorder=False):
    action = "positions" if reorder else "folders"
    page, pages, ids = _page(draft["folder_order"], page)
    rows = []
    for index, cid in enumerate(ids, page * PAGE_SIZE + 1):
        f = draft["folders"][cid]
        hidden = " · Hidden" if not f["visible"] else ""
        label = f"{index}. {f['icon']} {f['name']} ({len(draft['lists'][cid])}){hidden}"
        rows.append([button(label, "folderpos" if reorder else "manage", token(cid))])
    rows += _nav(action, page, pages)
    rows += [[button("➕ Create Folder", "create")], [button("⬅ Folder Management", "home")]]
    return ("↕ <b>REORDER FOLDERS</b>" if reorder else "📂 <b>MANAGE FOLDERS</b>") + "\n\nSelect a folder.", markup(rows)


def manage_panel(shop, d, cid):
    f = d["folders"][cid]
    items = d["lists"][cid]
    local = sum(i.startswith("product:") for i in items)
    icon, custom = _emoji_fields(shop, f)
    release = _emoji_release(shop, d, cid)
    pending = bool(release and _emoji_fields(shop, release["layout"]["folders"][cid]) != (icon, custom))
    status = ("Saved in draft — apply to live below" if pending else
              "Matches live emoji" if release else "Draft only — publish the new folder first")
    text = (f"{escape(icon)} <b>{escape(f['name'])}</b>\n\n"
            f"Position: {d['folder_order'].index(cid) + 1}\n"
            f"Products: {len(items)} ({local} local, {len(items)-local} API)\n"
            f"Visibility: {'Visible' if f['visible'] else 'Hidden'}\n"
            f"Emoji: {'Custom / animated' if custom else 'Normal'}\n"
            f"Emoji status: {status}\n"
            f"Button size: {BUTTON_SIZES[_button_size(f)]}\n\nOther folder changes remain draft only.")
    key = token(cid)
    rows = [[button("✏ Rename", "rename", key), button("😀 Edit Emoji", "icon", key)]]
    if pending:
        rows.append([button("✅ Apply Emoji to Live", "emojipreview", key, d["revision"], token(release["release_id"]))])
    return text, markup(rows + [
        [button("📐 Button Size", "size", key)],
        [button("➕ Add Products", "add", key)],
        [button("📋 View Products", "products", key, 0), button("➖ Remove Products", "remove", key)],
        [button("↕ Reorder Products", "products", key, 0)],
        [button("🔢 Change Folder Position", "folderpos", key)],
        [button("🙈 Hide Folder" if f["visible"] else "👁 Show Folder", "visibility", key)],
        [button("🗑 Delete Folder", "delete", key)],
        [button("⬅ Folders", "folders", 0)],
    ])


def button_size_panel(shop, d, cid):
    f = d["folders"][cid]
    published = restore_published(shop.folder_design_live)
    release_token = token(published["release_id"]) if published else "-"
    existing = published and cid in published["layout"]["folders"]
    current = _button_size(f)
    descriptions = {
        "auto": "Automatic fit", "small": "Up to 3 per row",
        "medium": "Up to 2 per row", "full": "1 per row",
    }
    rows = [[button(f"{'✅ ' if size == current else ''}{label} — {descriptions[size]}",
                    "sizeyes", token(cid), size, d["revision"], release_token)]
            for size, label in BUTTON_SIZES.items()]
    rows.append([button("⬅ Cancel", "manage", token(cid))])
    text = (f"📐 <b>BUTTON SIZE</b>\n\n{escape(f['name'])}\n"
            f"Current: {BUTTON_SIZES[current]}\n\nChoose the maximum buttons per row. Long names still receive enough space. "
            "Adjacent folders share a row when they fit; order stays unchanged.\n\n"
            + ("Your selection applies only this folder's button size to the live shop and draft immediately."
               if existing else "Your selection is saved in the draft. Publish this new folder to make it live."))
    return text, markup(rows)


def folder_position_panel(shop, d, cid):
    order = d["folder_order"]
    index = order.index(cid)
    key = token(cid)
    rows = []
    if index:
        rows.append([button("⬆ Move Up", "folderstep", key, -1)])
    if index < len(order) - 1:
        rows.append([button("⬇ Move Down", "folderstep", key, 1)])
    rows += [[button("🔢 Move to Position", "folderexact", key)],
             [button("⬅ Reorder Folders", "positions", 0), button("Manage Folder", "manage", key)]]
    return (f"↕ <b>{escape(_folder_name(shop, d, cid))}</b>\n\n"
            f"Position: {index + 1} / {len(order)}\nGrid order: left to right, then next row. Hidden folders are skipped in preview."), markup(rows)


def products_panel(shop, d, cid, page):
    key = token(cid)
    items = d["lists"][cid]
    page, pages, batch = _page(items, page)
    rows = []
    for index, item in enumerate(batch, page * PAGE_SIZE + 1):
        info = _item_info(shop, item)
        if not info:
            continue
        source = "API" if item.startswith("api_product:") else "Local"
        status = "✅" if info["enabled"] else "⏸"
        rows.append([button(f"{index}. {status} {info['name']} · {source}", "productpos", key, token(item))])
    rows += _nav("products", page, pages, key)
    if cid != shop.DEFAULT_CATEGORY_ID:
        rows += [[button("➕ Add Products", "add", key), button("➖ Remove Products", "remove", key)],
                 [button("⬅ Manage Folder", "manage", key)]]
    else:
        rows += [[button("⬅ Folder Management", "home")]]
    return (f"📦 <b>{escape(_folder_name(shop, d, cid))}</b>\n\n"
            f"{len(items)} configured products. Select a product to change its position."), markup(rows)


def product_position_panel(shop, d, cid, item):
    items = d["lists"][cid]
    index = items.index(item)
    key, ik = token(cid), token(item)
    rows = []
    if index:
        rows.append([button("⬆ Move Up", "productstep", key, ik, -1)])
    if index < len(items) - 1:
        rows.append([button("⬇ Move Down", "productstep", key, ik, 1)])
    rows += [[button("🔢 Move to Position", "productexact", key, ik)]]
    if cid != shop.DEFAULT_CATEGORY_ID:
        rows += [[button("➖ Move to Unassigned", "productremove", key, ik, d["revision"])]]
    rows += [[button("⬅ Products", "products", key, index // PAGE_SIZE)]]
    return (f"📦 <b>{escape(_item_name(shop, item))}</b>\n\n"
            f"Folder: {escape(_folder_name(shop, d, cid))}\n"
            f"Position: {index + 1}/{len(items)}"), markup(rows)


def _eligible(shop, d, cid, mode):
    if mode == "remove":
        return list(d["lists"][cid])
    return _active_items(shop, [item for key, items in d["lists"].items() if key != cid for item in items])


def selection_panel(shop, d, session):
    cid, mode = session["folder"], session["mode"]
    choices = _eligible(shop, d, cid, mode)
    q = session.get("query", "").casefold()
    if q:
        choices = [i for i in choices if q in _item_name(shop, i).casefold()]
    page, pages, batch = _page(choices, session.get("page", 0))
    session["page"] = page
    selected = set(session["selected"])
    nonce = session["nonce"]
    membership = {item: key for key, items in d["lists"].items() for item in items}
    rows = []
    for i in batch:
        source = "API" if i.startswith("api_product:") else "Local"
        origin = _folder_name(shop, d, membership[i])
        rows.append([button(f"{'✅' if i in selected else '☐'} [{source}] "
                            f"{short(_item_name(shop, i), 32)} · {short(origin, 16)}",
                            "select", nonce, token(i))])
    rows += _nav("selectpage", page, pages, nonce)
    rows += [[button("🔎 Search", "search", nonce), button("Clear search", "clearsearch", nonce)],
             [button(f"✅ Save Selected ({len(selected)})", "save", nonce)],
             [button("⬅ Cancel", "manage", token(cid))]]
    search = f"\nSearch: {escape(session['query'])}" if q else ""
    return (f"{'➖ REMOVE FROM' if mode == 'remove' else '➕ ADD TO'} "
            f"<b>{escape(_folder_name(shop, d, cid))}</b>\n\n"
            f"Selected: <b>{len(selected)}</b> · Matching: {len(choices)}{search}\n"
            "Selections are kept across pages. Only Save changes the draft."), markup(rows)


_COPY = {
    "en": ("Products", "Choose a product folder:", "No packages available."),
    "es": ("Productos", "Elige una carpeta de productos:", "No hay paquetes disponibles."),
    "ru": ("Товары", "Выберите папку товаров:", "Нет доступных пакетов."),
    "tr": ("Ürünler", "Bir ürün klasörü seçin:", "Kullanılabilir paket yok."),
    "fr": ("Produits", "Choisissez un dossier de produits :", "Aucun forfait disponible."),
    "de": ("Produkte", "Wähle einen Produktordner:", "Keine Pakete verfügbar."),
}

def _copy(shop, uid):
    return _COPY.get(shop.get_user_language(uid), _COPY["en"])


def _design_button(shop, label, data, styled, style=None, icon=None):
    return shop.make_styled_inline_button(label, callback_data=data,
        style=style if styled else None, icon_custom_emoji_id=icon if styled else None)


def _route(preview, action, *args):
    if preview:
        action = {"root": "preview", "folder": "previewfolder", "package": "previewitem", "home": "home"}[action]
    return (PREFIX if preview else LIVE_PREFIX) + ":".join([action, *map(str, args)])


def _design_nav(shop, uid, preview, action, page, pages, *args):
    if pages <= 1:
        return []
    row = []
    if page:
        row.append(InlineKeyboardButton(f"⬅ {shop.t(uid, 'previous')}", callback_data=_route(preview, action, *args, page-1)))
    row.append(InlineKeyboardButton(f"{page+1}/{pages}", callback_data=PREFIX+"noop" if preview else "noop"))
    if page+1 < pages:
        row.append(InlineKeyboardButton(f"{shop.t(uid, 'next')} ➡", callback_data=_route(preview, action, *args, page+1)))
    return [row]


def _folder_width(name):
    # Conservative display-width estimate, independent of normal/custom icon:
    # deduplicate combining marks and reserve icon space for all buttons.
    return sum(0 if unicodedata.combining(ch) or ch in "️︎‍" else
               2 if unicodedata.east_asian_width(ch) in {"W", "F"} else 1
               for ch in str(name))


def _folder_rows(buttons, folders):
    """Choose equal-width Telegram rows without reordering or clipping names."""
    counts = []
    for folder in folders:
        width = _folder_width(folder["name"])
        safe = 3 if width <= 9 else 2 if width <= 14 else 1
        counts.append(min(safe, BUTTON_COLUMNS[_button_size(folder)]))
    rows = []
    index = 0
    while index < len(buttons):
        size = next(n for n in (3, 2, 1)
                    if index + n <= len(buttons) and min(counts[index:index+n]) >= n)
        rows.append(buttons[index:index+size])
        index += size
    return rows


def emoji_preview_panel(shop, d, cid, revision, release_token, *, styled=True):
    release = _emoji_release(shop, d, cid)
    if (not release or d["revision"] != revision or token(release["release_id"]) != release_token):
        raise DraftError("The draft or live design changed. Open Edit Emoji again.")
    folder = d["folders"][cid]
    live_name = release["layout"]["folders"][cid]["name"]
    icon, custom = _emoji_fields(shop, folder)
    cancel = [button("⬅ Cancel", "manage", token(cid))]
    if custom and not styled:
        return ("⚠️ Telegram rejected the custom emoji preview. No live changes were made. "
                "Check the bot owner's Telegram Premium/custom emoji eligibility, or choose another emoji.", markup([cancel]))
    callback = PREFIX + f"emojiyes:{token(cid)}:{revision}:{release_token}"
    confirm = _design_button(shop, ("✅ Apply " if not custom else "") + ("" if custom else icon + " ") + live_name, callback, styled, "success", custom)
    if custom and confirm.to_dict().get("icon_custom_emoji_id") != custom:
        return emoji_preview_panel(shop, d, cid, revision, release_token, styled=False)
    return ("😀 <b>APPLY FOLDER EMOJI?</b>\n\n"
            f"{escape(live_name)}\nTap the preview button below to apply only this emoji to the live folder. "
            "Other draft changes, products and folder positions will stay unchanged.", markup([[confirm], cancel]))


def _visible_folder_ids(d):
    return [cid for cid in d["folder_order"] if d["folders"][cid]["visible"]
            and d["lists"][cid]]


def _visible_packages(shop, d, uid, cid, styled=True):
    result = []
    for item in d["lists"].get(cid, []):
        row = shop.configured_product_button_row(item, uid, styled=styled)
        if row:
            result.append((item, row[0]))
    return result


def _package_button(shop, item, original, uid, preview, styled):
    info = _item_info(shop, item)
    fields = original.to_dict()
    label = original.text
    # The original local renderer truncates an entire label; retain price/stock
    # for long product names with the existing pricing/notification logic.
    if info and item.startswith("product:"):
        pid = info["identity"]
        record = info["record"]
        name = shop.localized_product_name(record, uid)
        duration = shop.format_duration_text(record.get("month", ""))
        price = shop.format_product_price_for_user(pid, uid)
        stock = shop.get_display_stock(pid)
        stock_label = f"🔔 {shop.t(uid, 'notify')}" if stock <= 0 else f"📦 {stock} {shop.t(uid, 'pcs')}"
        suffix = f" - {price} | {stock_label}"
        prefix = "" if styled and fields.get("icon_custom_emoji_id") else shop._normal_icon_text(record) + " "
        name = f"{name} {duration}".strip()
        label = prefix + short(name, max(8, 60-len(prefix)-len(suffix))) + suffix
    elif not styled and fields.get("icon_custom_emoji_id") and info:
        label = shop._normal_icon_text(info["record"]) + " " + label
    data = _route(True, "package") if preview else original.callback_data
    return _design_button(shop, label, data, styled, fields.get("style"), fields.get("icon_custom_emoji_id"))


def design_panel(shop, d, user_id, category_id=None, page=0, *, preview=False, styled=True):
    """One layout for draft preview and live browsing, with safe fallback icons."""
    title, choose_folder, empty = _copy(shop, user_id)
    visible_folders = _visible_folder_ids(d)
    if category_id not in visible_folders:
        category_id = None
    rows = []
    if category_id is None:
        page, pages, batch = _page(visible_folders, page, PREVIEW_SIZE)
        buttons = []
        for cid in batch:
            f = d["folders"][cid]
            packages = _visible_packages(shop, d, user_id, cid, True)
            statuses = [b.to_dict().get("style") for _, b in packages]
            style = "danger" if statuses and all(v == "danger" for v in statuses) else None
            custom = shop._category_custom_emoji_id(f) if styled else None
            prefix = "" if custom else shop._category_normal_icon_text(f) + " "
            label = prefix + f["name"]
            buttons.append(_design_button(shop, label, _route(preview, "folder", token(cid), 0), styled, style, custom))
        rows = _folder_rows(buttons, [d["folders"][cid] for cid in batch])
        rows += _design_nav(shop, user_id, preview, "root", page, pages)
        end_data = _route(True, "home") if preview else "user_back_to_dashboard"
        end_label = "⬅ Folder Management" if preview else f"🏠 {shop.t(user_id, 'back_to_menu')}"
        rows.append([_design_button(shop, end_label, end_data, styled, None if preview else "danger")])
        text = f"🛍 <b>{escape(title.upper() if preview else title)}{' — DRAFT PREVIEW' if preview else ''}</b>\n\n{escape(choose_folder)}"
        if not visible_folders:
            text += f"\n{escape(empty)}"
        oversized = [d["folders"][cid]["name"] for cid in batch if _folder_width(d["folders"][cid]["name"]) > 34]
        if oversized:
            text += "\n\n" + "\n".join(escape(name) for name in oversized)
        if preview:
            text += "\nPreview only; customers still see the currently published shop."
            if not styled and any(shop._category_custom_emoji_id(d["folders"][cid]) for cid in batch):
                text += "\n⚠️ Plain-icon fallback: Telegram did not accept the styled preview."
            pending = len(_active_items(shop, d["lists"][shop.DEFAULT_CATEGORY_ID]))
            if pending:
                text += f"\n⚠️ {pending} unassigned product(s) are omitted. Assign them before publishing."
        else:
            flash = shop.render_flash_deal_banner(user_id)
            if flash:
                text = flash + "\n\n" + text
    else:
        packets = _visible_packages(shop, d, user_id, category_id, styled)
        page, pages, batch = _page(packets, page, PACKAGE_SIZE)
        for item, original in batch:
            rows.append([_package_button(shop, item, original, user_id, preview, styled)])
        rows += _design_nav(shop, user_id, preview, "folder", page, pages, token(category_id))
        origin = visible_folders.index(category_id)//PREVIEW_SIZE if category_id in visible_folders else 0
        rows.append([_design_button(shop, f"⬅ {title}", _route(preview, "root", origin), styled, "primary")])
        if not preview:
            rows.append([_design_button(shop, f"🏠 {shop.t(user_id, 'back_to_menu')}", "user_back_to_dashboard", styled, "danger")])
        folder_name = d["folders"][category_id]["name"]
        icon = shop._category_normal_icon_text(d["folders"][category_id])
        text = f"{escape(icon)} <b>{escape(folder_name)}</b>\n\n"
        if preview:
            text += f"{len(packets)} visible packages. Prices and stock reflect current product records.\nPreview only; purchasing is disabled."
        else:
            text += escape(shop.t(user_id, 'tap_product') if packets else empty)
    return text, markup(rows)


def preview_root(shop, d, user_id, page, custom=True):
    return design_panel(shop, d, user_id, page=page, preview=True, styled=custom)


def preview_folder(shop, d, user_id, cid, page, custom=True):
    return design_panel(shop, d, user_id, cid, page, preview=True, styled=custom)


def resolve_live_route(shop, data):
    """Resolve only current visible folder tokens; stale buttons return to root."""
    d = active_layout(shop)
    if not d:
        return None, 0
    try:
        action, *args = data[len(LIVE_PREFIX):].split(":")
        if action == "root" and len(args) == 1:
            return None, max(0, int(args[0]))
        if action == "folder" and len(args) == 2:
            cid = _folder_id(shop, d, args[0])
            if cid in _visible_folder_ids(d):
                return cid, max(0, int(args[1]))
    except (ValueError, TypeError):
        pass
    return None, 0


def _authorized(shop, update):
    user = getattr(update, "effective_user", None)
    return bool(user and shop.private_customer_admin(update) and shop.user_mode.get(user.id) == "admin")


def _temp(shop, uid):
    return shop.admin_temp.setdefault(uid, {})


def _set_step(shop, uid, step="home", **extra):
    shop.user_state[uid] = {"step": "folderdraft_" + step, **extra}


def _prompt(text, cancel_action="home", *parts):
    return text, markup([[button("⬅ Cancel", cancel_action, *parts)]])


async def _show(query, panel, fallback=None):
    text, keyboard = panel
    try:
        await query.edit_message_text(text=text, reply_markup=keyboard, parse_mode="HTML")
        return
    except Exception as exc:
        if "message is not modified" in str(exc).lower():
            return
    if fallback:
        text, keyboard = fallback
        try:
            await query.edit_message_text(text=text, reply_markup=keyboard, parse_mode="HTML")
            return
        except Exception as exc:
            if "message is not modified" in str(exc).lower():
                return
    await query.message.reply_text(text, reply_markup=keyboard, parse_mode="HTML")


async def _reply(update, panel):
    text, keyboard = panel
    message = getattr(update, "effective_message", None) or update.message
    await message.reply_text(text, reply_markup=keyboard, parse_mode="HTML")


def _session(shop, uid, draft, nonce):
    session = _temp(shop, uid).get("folder_selection")
    if not session or session.get("nonce") != nonce or session.get("revision") != draft["revision"]:
        raise DraftError("Selection expired or the draft changed. Open Add/Remove Products again.")
    if session["folder"] not in draft["folders"]:
        raise DraftError("Folder no longer exists.")
    return session


async def callback(shop, update, context):
    query = update.callback_query
    if not _authorized(shop, update):
        try:
            await query.answer("Admin access required.", show_alert=True)
        except TelegramError:
            pass
        return
    uid = update.effective_user.id
    action, *args = str(query.data)[len(PREFIX):].split(":")
    try:
        await query.answer("Preview only." if action == "previewitem" else None)
    except TelegramError:
        pass
    if action in {"noop", "previewitem"}:
        return
    d = layout(shop)
    panel = None
    fallback = None
    try:
        # Navigation explicitly clears a pending prompt, but retains an active
        # bulk selection only while its nonce-bound controls are being used.
        if action != "releaseyes":
            _temp(shop, uid).pop("folder_release", None)
        if action not in {"select", "selectpage", "search", "clearsearch", "save"}:
            _temp(shop, uid).pop("folder_selection", None)
        _set_step(shop, uid)
        if action == "home":
            panel = home(shop)
        elif action == "legacy":
            shop.reset_admin_temp(uid)
            shop.user_state[uid] = {"step": "admin_categories"}
            panel = (shop.render_admin_categories_text(), shop.admin_categories_keyboard())
        elif action in {"folders", "positions"}:
            panel = folders_panel(shop, d, args[0], action == "positions")
        elif action == "create":
            _set_step(shop, uid, "name")
            panel = _prompt("➕ <b>CREATE FOLDER</b>\n\nSend the folder name.")
        elif action in {"publish", "revert"}:
            revert = action == "revert"
            if revert and not shop.folder_design_live:
                raise DraftError("The original design is already live.")
            if not revert:
                _validate_release(shop, d)
            nonce = secrets.token_hex(8)
            _temp(shop, uid)["folder_release"] = {"nonce": nonce, "fingerprint": release_fingerprint(shop, d), "revert": revert}
            panel = release_panel(shop, d, nonce, revert=revert)
        elif action == "releaseyes":
            pending = _temp(shop, uid).pop("folder_release", None)
            if not pending or pending["nonce"] != args[0]:
                raise DraftError("Confirmation expired. Review and confirm again.")
            revert = pending["revert"]
            if revert:
                revert_to_legacy(shop, pending["fingerprint"])
            else:
                publish(shop, pending["fingerprint"])
            txt, kb = home(shop)
            panel = ("✅ Original design restored.\n\n" + txt if revert else "✅ New customer design published.\n\n" + txt, kb)
        elif action == "reset":
            panel = ("↩ <b>RESET DRAFT?</b>\n\nDiscard draft edits and reload the currently published layout. Live products are not changed.",
                     markup([[button("✅ Reset Draft", "resetyes", d["revision"])], [button("⬅ Cancel", "home")]]))
        elif action == "resetyes":
            reset_draft(shop, int(args[0]))
            panel = home(shop)
        elif action == "preview":
            panel = preview_root(shop, d, uid, args[0])
            fallback = preview_root(shop, d, uid, args[0], False)
        elif action in {"select", "selectpage", "search", "clearsearch", "save"}:
            session = _session(shop, uid, d, args[0])
            cid = session["folder"]
            if action == "select":
                item = _item_id(_eligible(shop, d, cid, session["mode"]), args[1])
                if not item:
                    raise DraftError("This product is no longer selectable.")
                if item in session["selected"]:
                    session["selected"].remove(item)
                else:
                    session["selected"].append(item)
            elif action == "selectpage":
                session["page"] = int(args[1])
            elif action == "search":
                _set_step(shop, uid, "search", nonce=session["nonce"])
                panel = _prompt("🔎 Send a product name or keyword.", "selectpage", session["nonce"], session["page"])
            elif action == "clearsearch":
                session.update(query="", page=0)
            elif action == "save":
                count = move_products(shop, cid, session["selected"], remove=session["mode"] == "remove",
                                      expected_revision=session["revision"])
                _temp(shop, uid).pop("folder_selection", None)
                txt, kb = manage_panel(shop, layout(shop), cid)
                panel = (f"✅ Saved {count} product(s) to the draft.\n\n{txt}", kb)
            if panel is None:
                panel = selection_panel(shop, d, session)
        else:
            cid = _folder_id(shop, d, args[0]) if args else None
            if cid is None:
                raise DraftError("Folder not found. Open Folder Management again.")
            root = shop.DEFAULT_CATEGORY_ID
            if action not in {"products", "productpos", "productstep", "productexact", "previewfolder"} and cid == root:
                raise DraftError("Unassigned cannot be renamed or deleted.")
            key = token(cid)
            if action == "manage":
                panel = manage_panel(shop, d, cid)
            elif action == "size":
                panel = button_size_panel(shop, d, cid)
            elif action == "sizeyes":
                is_live = set_folder_button_size(shop, cid, args[1], int(args[2]), args[3])
                txt, kb = manage_panel(shop, layout(shop), cid)
                panel = (f"✅ Button size saved: {BUTTON_SIZES[args[1]]}. "
                         + ("Live shop updated." if is_live else "Draft updated; publish the new folder to make it live.")
                         + "\n\n" + txt, kb)
            elif action == "emojipreview":
                panel = emoji_preview_panel(shop, d, cid, int(args[1]), args[2])
                fallback = emoji_preview_panel(shop, d, cid, int(args[1]), args[2], styled=False)
            elif action == "emojiyes":
                apply_folder_emoji(shop, cid, int(args[1]), args[2])
                txt, kb = manage_panel(shop, layout(shop), cid)
                panel = ("✅ Folder emoji updated in the live shop. Other draft changes remain unpublished.\n\n" + txt, kb)
            elif action in {"rename", "icon", "folderexact"}:
                _set_step(shop, uid, action, folder=cid, revision=d["revision"])
                prompt = {"rename": "Send the new folder name.", "icon": "Send one normal or Telegram custom emoji.",
                          "folderexact": f"Send a position from 1 to {len(d['folder_order'])}."}[action]
                panel = _prompt(escape(prompt), "manage", key)
            elif action == "visibility":
                edit_folder(shop, cid, visible=not d["folders"][cid]["visible"])
                panel = manage_panel(shop, layout(shop), cid)
            elif action == "folderpos":
                panel = folder_position_panel(shop, d, cid)
            elif action == "folderstep":
                move_folder(shop, cid, d["folder_order"].index(cid) + 1 + int(args[1]))
                panel = folder_position_panel(shop, layout(shop), cid)
            elif action == "delete":
                panel = (f"🗑 <b>DELETE DRAFT FOLDER?</b>\n\n{escape(_folder_name(shop,d,cid))}\n"
                         f"{len(d['lists'][cid])} products will return to Unassigned in the draft. No products will be deleted.",
                         markup([[button("✅ Delete Folder", "deleteyes", key, d["revision"])],
                                 [button("⬅ Cancel", "manage", key)]]))
            elif action == "deleteyes":
                count = delete_folder(shop, cid, int(args[1]))
                txt, kb = folders_panel(shop, layout(shop), 0)
                panel = (f"✅ Draft folder deleted; {count} product(s) moved to Unassigned.\n\n{txt}", kb)
            elif action in {"add", "remove"}:
                session = {"folder": cid, "mode": action, "nonce": secrets.token_hex(5),
                           "revision": d["revision"], "selected": [], "query": "", "page": 0}
                _temp(shop, uid)["folder_selection"] = session
                panel = selection_panel(shop, d, session)
            elif action == "products":
                panel = products_panel(shop, d, cid, args[1])
            elif action == "previewfolder":
                panel = preview_folder(shop, d, uid, cid, args[1])
                fallback = preview_folder(shop, d, uid, cid, args[1], False)
            elif action in {"productpos", "productstep", "productexact", "productremove"}:
                item = _item_id(d["lists"][cid], args[1])
                if not item:
                    raise DraftError("Product not found in this folder.")
                if action == "productpos":
                    panel = product_position_panel(shop, d, cid, item)
                elif action == "productstep":
                    move_product(shop, cid, item, d["lists"][cid].index(item) + 1 + int(args[2]))
                    panel = product_position_panel(shop, layout(shop), cid, item)
                elif action == "productexact":
                    _set_step(shop, uid, "productexact", folder=cid, item=item, revision=d["revision"])
                    panel = _prompt(f"Send a position from 1 to {len(d['lists'][cid])}.", "productpos", key, token(item))
                elif action == "productremove":
                    move_products(shop, cid, [item], remove=True, expected_revision=int(args[2]))
                    panel = products_panel(shop, layout(shop), cid, 0)
            else:
                raise DraftError("This action is no longer available.")
    except (DraftError, IndexError, KeyError, ValueError) as exc:
        panel = (f"❌ {escape(str(exc) if isinstance(exc, DraftError) else 'Invalid or expired action.')}\n\nOpen Folder Management to continue.",
                 markup([[button("⬅ Folder Management", "home")]]))
    await _show(query, panel, fallback)


async def handle_input(shop, update, context, *, sticker=False):
    user = getattr(update, "effective_user", None)
    uid = getattr(user, "id", None)
    state = shop.user_state.get(uid, {})
    step = str(state.get("step", ""))
    if not step.startswith("folderdraft_") or not _authorized(shop, update):
        return False
    action = step[len("folderdraft_"):]
    if action == "home":
        return False
    message = getattr(update, "effective_message", None) or getattr(update, "message", None)
    if message is None:
        return False
    text = str(getattr(message, "text", "") or "").strip()
    if not sticker and text in NAV_LABELS:
        _set_step(shop, uid)
        _temp(shop, uid).pop("folder_selection", None)
        return False
    if sticker and action not in {"newicon", "icon"}:
        return False
    try:
        d = layout(shop)
        cid = state.get("folder")
        if state.get("revision") is not None and state["revision"] != d["revision"]:
            raise DraftError("The draft has changed. Cancel and open this action again.")
        if action == "name":
            name = _validate_name(d, text)
            _set_step(shop, uid, "newicon", name=name, revision=d["revision"])
            panel = _prompt(f"😀 <b>{escape(name)}</b>\n\nSend one normal or Telegram custom emoji.")
        elif action in {"newicon", "icon"}:
            icon, custom, error = shop._extract_supported_icon_from_message(message)
            if error:
                await _reply(update, (error, _prompt("", "manage", token(cid))[1] if cid else _prompt("")[1]))
                return True
            if action == "newicon":
                cid = create_folder(shop, state["name"], icon, custom)
            else:
                edit_folder(shop, cid, icon=icon, icon_custom_emoji_id=custom)
            _set_step(shop, uid)
            txt, kb = manage_panel(shop, layout(shop), cid)
            panel = ("✅ Folder emoji saved in draft. To update an existing live folder, choose Apply Emoji to Live below. New folders require Publish New Design.\n\n" + txt, kb)
        elif action == "rename":
            edit_folder(shop, cid, name=text)
            _set_step(shop, uid)
            panel = manage_panel(shop, layout(shop), cid)
        elif action in {"folderexact", "productexact"}:
            try:
                position = int(text)
            except ValueError:
                raise DraftError("Send a positive whole number.")
            if action == "folderexact":
                move_folder(shop, cid, position)
                panel = folder_position_panel(shop, layout(shop), cid)
            else:
                move_product(shop, cid, state["item"], position)
                panel = product_position_panel(shop, layout(shop), cid, state["item"])
            _set_step(shop, uid)
        elif action == "search":
            session = _session(shop, uid, d, state["nonce"])
            session.update(query=text[:120], page=0)
            _set_step(shop, uid)
            panel = selection_panel(shop, d, session)
        else:
            return False
    except (DraftError, KeyError) as exc:
        panel = (f"❌ {escape(str(exc) if isinstance(exc, DraftError) else 'Action expired.')}", 
                 markup([[button("⬅ Cancel", "manage", token(cid))]] if cid and cid in d["folders"] else [[button("⬅ Cancel", "home")]]))
    await _reply(update, panel)
    return True
