"""Publication, shared rendering and navigation tests; offline synthetic catalog."""
import asyncio
import copy
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from telegram.error import BadRequest

import bot
import folder_management as fd
from test_folder_management import (catalog, callback_update, click, current_keyboard,
                                   key, keyboard_buttons, snapshot_live, REAL_STRICT_SAVE)


@pytest.fixture(autouse=True)
def isolate_release(monkeypatch):
    monkeypatch.setattr(bot, "folder_design_live", {})


def assign_root():
    cid = fd.create_folder(bot, "Gemini", "✨")
    fd.move_products(bot, cid, list(fd.layout(bot)["lists"][bot.DEFAULT_CATEGORY_ID]))
    return cid


def publish():
    fd.publish(bot, fd.release_fingerprint(bot))


def open_shop(f, category=None, page=0, reset=True):
    source = SimpleNamespace(from_user=SimpleNamespace(id=f.user_id), chat_id=f.user_id,
                             reply_text=AsyncMock())
    asyncio.run(bot.send_shop_cards_message(source, category_id=category, page=page, reset=reset))
    call = source.reply_text.await_args
    return {**call.kwargs, "text": call.args[0] if call.args else call.kwargs.get("text")}


def click_live(f, data):
    u = callback_update(f, data)
    with patch.object(bot, "ensure_channel_access", new_callable=AsyncMock, return_value=True):
        with patch.object(bot, "ensure_user"):
            asyncio.run(bot.handle_callback(u, SimpleNamespace()))
    return u.callback_query


def test_deploy_default_keeps_original_customer_menu_and_draft(catalog):
    f, _ = catalog
    before = open_shop(f)
    new = fd.create_folder(bot, "Gemini", "✨")
    fd.move_products(bot, new, ["product:first"])
    after = open_shop(f)
    assert after["text"] == before["text"]
    assert after["reply_markup"].to_dict() == before["reply_markup"].to_dict()
    assert fd.active_layout(bot) is None


def test_publish_two_step_preserves_all_original_records(catalog):
    f, save = catalog
    before = snapshot_live()
    cid = assign_root()
    q = click(f, "fd:publish")
    assert not bot.folder_design_live
    confirmation = key(current_keyboard(q), "Confirm Publish")
    assert "Total active products: 4" in q.edit_message_text.await_args.kwargs["text"]
    q = click(f, confirmation)
    assert "New customer design published" in q.edit_message_text.await_args.kwargs["text"]
    assert fd.active_layout(bot)["lists"][cid] == ["product:first", bot.api_product_shop_order_item("gemini-api", "seller_2")]
    assert snapshot_live() == before
    assert save.call_count == 3
    # A pressed confirmation is single-use.
    q = click(f, confirmation)
    assert "expired" in q.edit_message_text.await_args.kwargs["text"]
    assert save.call_count == 3


def test_unconfirmed_wrong_user_group_stale_and_cancelled_publish(catalog):
    f, save = catalog
    assign_root()
    q = click(f, "fd:publish")
    confirm = key(current_keyboard(q), "Confirm Publish")
    for kwargs in ({"uid": 999}, {"chat_type": "group"}, {"chat_id": 999}):
        denied = click(f, confirm, **kwargs)
        assert "Admin access required" in denied.answer.await_args.args[0]
    fd.edit_folder(bot, "codex", name="New Codex")
    q = click(f, confirm)
    assert "changed" in q.edit_message_text.await_args.kwargs["text"]
    assert not bot.folder_design_live
    q = click(f, "fd:publish")
    confirm = key(current_keyboard(q), "Confirm Publish")
    click(f, "fd:home")
    q = click(f, confirm)
    assert "expired" in q.edit_message_text.await_args.kwargs["text"]
    assert save.call_count == 3


def test_catalog_change_requires_new_confirmation_but_stock_price_dont(catalog):
    f, _ = catalog
    cid = assign_root()
    fingerprint = fd.release_fingerprint(bot)
    f.add_local("new", "New product", 8)
    with pytest.raises(fd.DraftError, match="changed"):
        fd.publish(bot, fingerprint)
    fd.move_products(bot, cid, ["product:new"])
    fingerprint = fd.release_fingerprint(bot)
    bot.PRODUCTS["first"]["price"] = 9
    bot.PRODUCTS["first"]["display_stock"] = 3
    fd.publish(bot, fingerprint)
    assert "product:new" in fd.active_layout(bot)["lists"][cid]


def test_root_grid_and_folder_package_callbacks_match_original(catalog):
    f, _ = catalog
    cid = fd.create_folder(bot, "Gemini", "✨")
    fd.move_products(bot, cid, ["product:first", bot.api_product_shop_order_item("gemini-api", "seller_2")])
    fd.move_folder(bot, cid, 1)
    publish()
    root = open_shop(f)["reply_markup"]
    assert len(root.inline_keyboard[0]) == 3
    assert "Gemini" in root.inline_keyboard[0][0].text
    assert "Codex" in root.inline_keyboard[0][1].text
    assert root.inline_keyboard[0][2].to_dict()["icon_custom_emoji_id"] == "1234567890"
    q = click_live(f, root.inline_keyboard[0][0].callback_data)
    packages = current_keyboard(q)
    assert packages.inline_keyboard[0][0].callback_data == "shop_buy_first"
    assert "$2.20" in packages.inline_keyboard[0][0].text
    assert "1 Pcs" in packages.inline_keyboard[0][0].text
    assert packages.inline_keyboard[1][0].callback_data == "api_shop_view_" + bot.api_shop_callback_token("gemini-api", "seller_2")
    assert all(len(row) == 1 for row in packages.inline_keyboard)
    assert all(len(b.callback_data.encode()) <= 64 for b in keyboard_buttons(packages))
    preview = fd.preview_folder(bot, fd.layout(bot), f.user_id, cid, 0)[1]
    assert [row[0].text for row in preview.inline_keyboard[:2]] == [row[0].text for row in packages.inline_keyboard[:2]]
    assert all(b.callback_data.startswith("fd:") for b in keyboard_buttons(preview))


def test_current_price_stock_notify_and_no_disabled_listing(catalog):
    f, _ = catalog
    cid = assign_root()
    publish()
    bot.PRODUCTS["first"]["price"] = 4.5
    bot.PRODUCTS["first"]["display_stock"] = 0
    mapping = bot.api_product_mappings[bot.seller_api_mapping_key("gemini-api", "seller_2")]
    mapping["enabled"] = False
    kb = open_shop(f, cid)["reply_markup"]
    b = kb.inline_keyboard[0][0]
    assert b.callback_data == "shop_notify_first"
    assert "4.50" in b.text and "Notify" in b.text
    assert b.to_dict()["style"] == "danger"
    assert not any((b.callback_data or "").startswith("api_shop_view_") for b in keyboard_buttons(kb))


def test_draft_edits_after_publish_do_not_leak_until_republished(catalog):
    f, _ = catalog
    assign_root()
    publish()
    baseline = open_shop(f)["reply_markup"].to_dict()
    fd.edit_folder(bot, "codex", name="Renamed", visible=False)
    fd.move_products(bot, "claude", ["product:first"])
    assert open_shop(f)["reply_markup"].to_dict() == baseline
    publish()
    assert "ChatGPT Codex Token" not in str(open_shop(f)["reply_markup"].to_dict())
    assert "product:first" in fd.active_layout(bot)["lists"]["claude"]
    # Old hidden folder callback can no longer open that folder.
    q = click_live(f, "fl:folder:" + fd.token("codex") + ":0")
    assert "Choose a product folder" in q.edit_message_text.await_args.kwargs["text"]


def test_new_product_reconciles_and_deleted_product_disappears(catalog):
    f, _ = catalog
    assign_root()
    publish()
    f.add_local("new", "Added later", 4, category_id="codex")
    del bot.PRODUCTS["second"]
    listing = fd.active_layout(bot)["lists"]["codex"]
    assert listing == ["product:new"]
    kb = open_shop(f, "codex")["reply_markup"]
    assert kb.inline_keyboard[0][0].callback_data == "shop_buy_new"


def test_revert_restores_legacy_and_keeps_draft(catalog):
    f, _ = catalog
    before = open_shop(f)["reply_markup"].to_dict()
    cid = assign_root()
    publish()
    q = click(f, "fd:revert")
    assert fd.active_layout(bot)
    q = click(f, key(current_keyboard(q), "Confirm Restore"))
    assert "Original design restored" in q.edit_message_text.await_args.kwargs["text"]
    assert fd.active_layout(bot) is None
    assert fd.layout(bot)["lists"][cid] == ["product:first", bot.api_product_shop_order_item("gemini-api", "seller_2")]
    assert open_shop(f)["reply_markup"].to_dict() == before
    q = click_live(f, "fl:folder:" + fd.token(cid) + ":0")
    assert current_keyboard(q).to_dict() == before


def test_release_failure_restores_draft_and_active_state(catalog):
    _, save = catalog
    assign_root()
    publish()
    fd.edit_folder(bot, "codex", name="Draft only")
    old = copy.deepcopy((bot.folder_design_draft, bot.folder_design_live))
    save.side_effect = OSError("fake storage outage")
    with pytest.raises(fd.DraftError, match="Could not confirm"):
        publish()
    assert (bot.folder_design_draft, bot.folder_design_live) == old
    with pytest.raises(fd.DraftError, match="Could not confirm"):
        fd.revert_to_legacy(bot, fd.release_fingerprint(bot))
    assert (bot.folder_design_draft, bot.folder_design_live) == old


def test_publication_persists_through_restart(catalog, monkeypatch, tmp_path):
    f, _ = catalog
    monkeypatch.setattr(bot, "save_bot_state_strict", REAL_STRICT_SAVE)
    monkeypatch.setattr(bot, "USE_DATABASE", False)
    monkeypatch.setattr(bot, "BOT_STATE_FILE", str(tmp_path / "bot_state.json"))
    cid = assign_root()
    publish()
    expected = copy.deepcopy(bot.folder_design_live)
    assert json.loads((tmp_path / "bot_state.json").read_text())["folder_design_live"] == expected
    bot.folder_design_live.clear()
    bot.folder_design_draft.clear()
    bot.load_bot_state()
    assert bot.folder_design_live == expected
    assert fd.active_layout(bot)["lists"][cid] == ["product:first", bot.api_product_shop_order_item("gemini-api", "seller_2")]
    assert bot.PRODUCTS["first"]["category_id"] == bot.DEFAULT_CATEGORY_ID
    fd.revert_to_legacy(bot, fd.release_fingerprint(bot))
    bot.load_bot_state()
    assert not bot.folder_design_live and cid in fd.layout(bot)["folders"]


def test_pagination_and_back_to_source_folder(catalog):
    f, _ = catalog
    assign_root()
    for i in range(25):
        cid = fd.create_folder(bot, f"Brand {i}", "📁")
        f.add_local(f"brand{i}", f"Brand item {i}", 1)
        fd.move_products(bot, cid, [f"product:brand{i}"])
    for i in range(20):
        f.add_local(f"extra{i}", f"Item {i}", 1, category_id="codex")
    publish()
    root = open_shop(f)["reply_markup"]
    assert [len(row) for row in root.inline_keyboard[:8]] == [3] * 8
    page2 = click_live(f, key(root, "Next"))
    assert "2/2" in str(current_keyboard(page2).to_dict())
    packages = click_live(f, "fl:folder:" + fd.token("codex") + ":1")
    assert "2/2" in str(current_keyboard(packages).to_dict())
    back = click_live(f, "back_shop_cards")
    assert current_keyboard(back).to_dict() == current_keyboard(packages).to_dict()


def test_plain_fallback_strips_custom_icons_and_preserves_callback(catalog):
    f, _ = catalog
    bot.PRODUCTS["first"]["icon_custom_emoji_id"] = "1234567890"
    cid = assign_root()
    publish()
    source = SimpleNamespace(from_user=SimpleNamespace(id=f.user_id), chat_id=f.user_id,
                             reply_text=AsyncMock(side_effect=[BadRequest("Invalid icon"), None]))
    asyncio.run(bot.send_shop_cards_message(source, category_id=cid))
    first, second = source.reply_text.await_args_list
    a, b = first.kwargs["reply_markup"], second.kwargs["reply_markup"]
    assert any(x.to_dict().get("icon_custom_emoji_id") for x in keyboard_buttons(a))
    assert all(not x.to_dict().get("icon_custom_emoji_id") and not x.to_dict().get("style") for x in keyboard_buttons(b))
    assert [x.callback_data for x in keyboard_buttons(a)] == [x.callback_data for x in keyboard_buttons(b)]


def test_reset_draft_uses_published_layout_not_legacy(catalog):
    _, _ = catalog
    cid = assign_root()
    publish()
    fd.delete_folder(bot, cid)
    fd.reset_draft(bot, fd.layout(bot)["revision"])
    assert fd.layout(bot)["lists"][cid] == ["product:first", bot.api_product_shop_order_item("gemini-api", "seller_2")]


def test_long_product_label_keeps_price_and_stock(catalog):
    f, _ = catalog
    bot.PRODUCTS["first"]["name"] = "Long Product Name " * 12
    cid = assign_root()
    publish()
    button = open_shop(f, cid)["reply_markup"].inline_keyboard[0][0]
    assert "$2.20" in button.text and "1 Pcs" in button.text
    assert len(button.text) <= 60


def test_publish_rejects_hiding_all_available_products_even_with_empty_folder(catalog):
    _, save = catalog
    fd.move_products(bot, "codex", list(fd.layout(bot)["lists"][bot.DEFAULT_CATEGORY_ID]))
    fd.edit_folder(bot, "codex", visible=False)
    fd.edit_folder(bot, "claude", visible=False)
    fd.create_folder(bot, "Empty visible folder", "📁")
    with pytest.raises(fd.DraftError, match="All available products"):
        publish()
    assert not bot.folder_design_live and save.call_count == 4


def test_customer_navigation_channel_check_and_plain_stale_callbacks(catalog):
    f, _ = catalog
    assign_root()
    publish()
    u = callback_update(f, "fl:folder:" + fd.token("codex") + ":0")
    with patch.object(bot, "ensure_channel_access", new_callable=AsyncMock, return_value=False) as gate:
        with patch.object(bot, "ensure_user"):
            asyncio.run(bot.handle_callback(u, SimpleNamespace()))
    gate.assert_awaited_once()
    u.callback_query.edit_message_text.assert_not_awaited()
    for invalid in ["fl:folder:nonexistent:0", "fl:root:bad", "fl:folder", "fl:other"]:
        q = click_live(f, invalid)
        assert "Choose a product folder" in q.edit_message_text.await_args.kwargs["text"]


def test_uncategorized_is_admin_only_and_blocks_publication(catalog):
    f, save = catalog
    assert "Unassigned: <b>2</b>" in fd.home(bot)[0]
    preview_text, preview_buttons = fd.preview_root(bot, fd.layout(bot), f.user_id, 0)
    assert "2 unassigned product(s)" in preview_text
    assert not any('Uncategorized' in b.text or 'Unassigned' in b.text for b in keyboard_buttons(preview_buttons))
    q = click(f, "fd:publish")
    assert "still need a folder" in q.edit_message_text.await_args.kwargs["text"]
    assert not bot.folder_design_live
    direct_preview = fd.preview_folder(bot, fd.layout(bot), f.user_id, bot.DEFAULT_CATEGORY_ID, 0)
    assert direct_preview[1].to_dict() == preview_buttons.to_dict()
    save.assert_not_called()


def test_new_local_and_api_product_unassigned_until_folder_published(catalog):
    f, _ = catalog
    cid = assign_root()
    publish()
    f.add_local("later", "New local", 4)
    f.add_api("later-api", "seller_2")
    root = bot.DEFAULT_CATEGORY_ID
    assert len(fd.active_layout(bot)["lists"][root]) == 2
    assert "2 product(s) are not yet listed" in fd.home(bot)[0]
    grid = open_shop(f)["reply_markup"].to_dict()
    assert open_shop(f, root)["reply_markup"].to_dict() == grid
    assert current_keyboard(click_live(f, f"fl:folder:{fd.token(root)}:0")).to_dict() == grid
    assert "New local" not in str(grid)
    fd.move_products(bot, cid, list(fd.layout(bot)["lists"][root]))
    with pytest.raises(fd.DraftError, match="still need a folder"):
        # The active snapshot still has pending records; the newly assigned draft is valid.
        fd._validate_release(bot, fd.active_layout(bot))
    assert "New local" not in str(open_shop(f, cid)["reply_markup"].to_dict())
    publish()
    assert "New local" in str(open_shop(f, cid)["reply_markup"].to_dict())
    assert "later-api" in str(fd.active_layout(bot)["lists"][cid])


def test_new_legacy_folder_requires_design_publish(catalog):
    f, _ = catalog
    assign_root()
    publish()
    f.add_category("brandnew", "New Brand")
    f.add_local("brand-product", "New brand item", 10, category_id="brandnew")
    assert "brandnew" not in fd.active_layout(bot)["folders"]
    assert "brandnew" in fd.layout(bot)["folders"]
    assert "New Brand" not in str(open_shop(f)["reply_markup"].to_dict())
    publish()
    assert "New Brand" in str(open_shop(f)["reply_markup"].to_dict())


def test_admin_cannot_create_generic_unassigned_customer_folder(catalog):
    for name in ["Uncategorized", "Unassigned", "Uncategorized Products", "Unassigned Products"]:
        with pytest.raises(fd.DraftError, match="brand or service"):
            fd.create_folder(bot, name, "📁")

def test_active_only_draft_preserves_stock_out_local_and_api(catalog):
    f, _ = catalog
    cid = assign_root()
    local = bot.PRODUCTS["first"]
    local["display_stock"] = 0
    api = bot.api_product_mappings[bot.seller_api_mapping_key("gemini-api", "seller_2")]
    api["last_stock"] = 0
    bot.PRODUCTS["second"]["enabled"] = False
    bot.api_product_mappings[bot.seller_api_mapping_key("claude-api", "seller_3")]["enabled"] = False
    before = snapshot_live()
    d = fd.layout(bot)
    assert d["lists"][cid] == ["product:first", bot.api_product_shop_order_item("gemini-api", "seller_2")]
    assert d["lists"]["codex"] == d["lists"]["claude"] == []
    assert set(d["lists"][bot.DEFAULT_CATEGORY_ID]) == {"product:second", bot.api_product_shop_order_item("claude-api", "seller_3")}
    assert "Inactive (admin only): <b>2</b>" in fd.home(bot)[0]
    assert "Unassigned: <b>0</b>" in fd.home(bot)[0]
    with pytest.raises(fd.DraftError, match="paused"):
        fd.move_products(bot, cid, ["product:second"])
    assert "product:second" not in fd._eligible(bot, d, cid, "add")
    preview = fd.preview_root(bot, d, f.user_id, 0)[1]
    assert "Codex" not in str(preview.to_dict()) and "Claude" not in str(preview.to_dict())
    publish()
    assert snapshot_live() == before
    assert open_shop(f)["reply_markup"].inline_keyboard[0][0].text.endswith("Gemini")
    buttons = keyboard_buttons(open_shop(f, cid)["reply_markup"])
    assert any(b.callback_data == "shop_notify_first" and "Notify" in b.text for b in buttons)
    assert any((b.callback_data or "").startswith("api_shop_") and "Notify" in b.text for b in buttons)
    assert fd.resolve_live_route(bot, f"fl:folder:{fd.token('codex')}:0") == (None, 0)


def test_visibility_changes_invalidate_confirmation_and_reactivated_unassigned_blocks(catalog):
    _, _ = catalog
    bot.PRODUCTS["first"]["enabled"] = False
    bot.api_product_mappings[bot.seller_api_mapping_key("gemini-api", "seller_2")]["enabled"] = False
    fingerprint = fd.release_fingerprint(bot)
    bot.PRODUCTS["first"]["enabled"] = True
    with pytest.raises(fd.DraftError, match="changed"):
        fd.publish(bot, fingerprint)
    with pytest.raises(fd.DraftError, match="still need a folder"):
        publish()
    bot.PRODUCTS["first"]["enabled"] = False
    publish()
    bot.PRODUCTS["first"]["enabled"] = True
    assert "1 product(s) are not yet listed" in fd.home(bot)[0]


def test_live_folder_disappears_when_last_product_is_disabled_and_returns_on_reactivation(catalog):
    f, _ = catalog
    assign_root()
    publish()
    release = copy.deepcopy(bot.folder_design_live)
    assert "Codex" in str(open_shop(f)["reply_markup"].to_dict())
    bot.PRODUCTS["second"]["hidden"] = True
    grid = open_shop(f)["reply_markup"].to_dict()
    assert "Codex" not in str(grid)
    assert open_shop(f, "codex")["reply_markup"].to_dict() == grid
    assert current_keyboard(click_live(f, f"fl:folder:{fd.token('codex')}:0")).to_dict() == grid
    assert bot.folder_design_live == release
    bot.PRODUCTS["second"]["hidden"] = False
    assert "Codex" in str(open_shop(f)["reply_markup"].to_dict())
