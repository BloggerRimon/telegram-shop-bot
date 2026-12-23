"""Isolated folder-layout tests. No Telegram/provider calls or production data."""
import asyncio
import copy
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest
from telegram.error import BadRequest

import bot
import folder_management as fd
from test_phase15 import Phase15StateMixin

REAL_STRICT_SAVE = bot.save_bot_state_strict


@pytest.fixture
def catalog(monkeypatch):
    fixture = Phase15StateMixin()
    fixture.setUp()
    monkeypatch.setattr(bot, "folder_design_draft", {})
    save = Mock()
    monkeypatch.setattr(bot, "save_bot_state_strict", save)
    monkeypatch.setattr(bot, "is_admin", lambda uid: uid == fixture.user_id)
    bot.user_mode[fixture.user_id] = "admin"
    fixture.add_category("codex", "ChatGPT Codex Token", "🔑")
    fixture.add_category("claude", "Claude Token", "✳️")
    bot.CATEGORIES["claude"]["icon_custom_emoji_id"] = "1234567890"
    fixture.add_local("first", "Gemini AI Plus", 2.2, category_id=bot.DEFAULT_CATEGORY_ID)
    fixture.add_local("second", "Local Codex", 3.5, category_id="codex")
    fixture.add_api("claude-api", "seller_3", category_id="claude")
    fixture.add_api("gemini-api", "seller_2")
    yield fixture, save
    fixture.tearDown()


def snapshot_live():
    return copy.deepcopy((bot.PRODUCTS, bot.CATEGORIES, bot.api_product_mappings,
                          bot.product_order, bot.category_order, bot.shop_order,
                          bot.user_wallet, bot.all_orders, bot.all_transactions))


def keyboard_buttons(markup):
    return [b for row in markup.inline_keyboard for b in row]


def key(markup, text):
    return next(b.callback_data for b in keyboard_buttons(markup) if text in b.text)


def callback_update(f, data, *, uid=None, chat_type="private", chat_id=None):
    uid = f.user_id if uid is None else uid
    user = SimpleNamespace(id=uid)
    chat = SimpleNamespace(id=uid if chat_id is None else chat_id, type=chat_type)
    query = SimpleNamespace(data=data, from_user=user, answer=AsyncMock(),
                            edit_message_text=AsyncMock(),
                            message=SimpleNamespace(chat_id=chat.id, reply_text=AsyncMock()))
    return SimpleNamespace(callback_query=query, effective_user=user, effective_chat=chat)


def text_update(f, text="", sticker=None):
    user = SimpleNamespace(id=f.user_id)
    message = SimpleNamespace(text=text, entities=[], caption_entities=[], sticker=sticker,
                              reply_text=AsyncMock(), chat_id=f.user_id)
    return SimpleNamespace(effective_user=user, effective_chat=SimpleNamespace(id=f.user_id, type="private"),
                           message=message, effective_message=message)


def click(f, data, **kwargs):
    u = callback_update(f, data, **kwargs)
    asyncio.run(bot.handle_callback(u, SimpleNamespace()))
    return u.callback_query


def current_keyboard(q):
    return q.edit_message_text.await_args.kwargs["reply_markup"]


def draft_item(api_id, provider):
    return bot.api_product_shop_order_item(api_id, provider)


def test_initial_layout_preserves_ids_order_existing_token_folders(catalog):
    _, save = catalog
    before = snapshot_live()
    d = fd.layout(bot)
    assert d["folder_order"] == ["codex", "claude"]
    assert d["folders"]["claude"]["icon_custom_emoji_id"] == "1234567890"
    assert d["lists"]["codex"] == ["product:second"]
    assert d["lists"]["claude"] == [draft_item("claude-api", "seller_3")]
    assert len(d["lists"][bot.DEFAULT_CATEGORY_ID]) == 2
    assert not bot.folder_design_draft
    assert snapshot_live() == before
    save.assert_not_called()


def test_create_rename_icon_and_bulk_move_are_draft_only(catalog):
    _, save = catalog
    before = snapshot_live()
    cid = fd.create_folder(bot, "Gemini", "✨", "12345")
    fd.edit_folder(bot, cid, name="Gemini AI", icon="🌟")
    fd.move_products(bot, cid, ["product:first", draft_item("gemini-api", "seller_2")])
    d = fd.layout(bot)
    assert d["folders"][cid] == {"name": "Gemini AI", "icon": "🌟", "visible": True}
    assert d["lists"][cid] == ["product:first", draft_item("gemini-api", "seller_2")]
    assert d["lists"][bot.DEFAULT_CATEGORY_ID] == []
    assert snapshot_live() == before
    assert save.call_count == 3


def test_duplicate_names_and_invalid_positions_are_rejected(catalog):
    _, save = catalog
    with pytest.raises(fd.DraftError, match="already exists"):
        fd.create_folder(bot, "claude token", "📁")
    with pytest.raises(fd.DraftError):
        fd.move_folder(bot, "codex", 3)
    with pytest.raises(fd.DraftError):
        fd.move_product(bot, "codex", "product:second", 0)
    assert not bot.folder_design_draft
    save.assert_not_called()


def test_folder_and_product_reordering_preserve_membership_and_live(catalog):
    _, _ = catalog
    before = snapshot_live()
    fd.move_folder(bot, "claude", 1)
    fd.move_products(bot, "codex", ["product:first", draft_item("gemini-api", "seller_2")])
    fd.move_product(bot, "codex", draft_item("gemini-api", "seller_2"), 1)
    d = fd.layout(bot)
    assert d["folder_order"] == ["claude", "codex"]
    assert d["lists"]["codex"] == [draft_item("gemini-api", "seller_2"), "product:second", "product:first"]
    assert snapshot_live() == before


def test_remove_and_delete_draft_folder_return_both_sources_to_root(catalog):
    _, _ = catalog
    before = snapshot_live()
    fd.move_products(bot, "codex", [draft_item("claude-api", "seller_3")])
    fd.move_products(bot, "codex", ["product:second"], remove=True)
    assert fd.delete_folder(bot, "codex") == 1
    d = fd.layout(bot)
    assert "codex" not in d["folders"]
    assert "codex" not in d["folder_order"]
    assert "product:second" in d["lists"][bot.DEFAULT_CATEGORY_ID]
    assert draft_item("claude-api", "seller_3") in d["lists"][bot.DEFAULT_CATEGORY_ID]
    assert snapshot_live() == before


def test_reconcile_new_live_products_and_new_folders_without_overwriting_draft(catalog):
    fixture, _ = catalog
    fd.move_products(bot, "codex", ["product:first"])
    fd.edit_folder(bot, "codex", name="Custom Codex")
    fixture.add_category("newlive", "New live folder")
    fixture.add_local("new", "New stock", 3, category_id="newlive")
    d = fd.layout(bot)
    assert d["lists"]["codex"] == ["product:second", "product:first"]
    assert d["folders"]["codex"]["name"] == "Custom Codex"
    assert d["lists"]["newlive"] == ["product:new"]
    assert d["base_signature"] != fd.signature(fd.live_layout(bot))
    assert "Live catalog layout changed" in fd.home(bot)[0]


def test_deleted_or_disabled_items_are_handled_without_duplication(catalog):
    fixture, _ = catalog
    fd.move_products(bot, "codex", ["product:first"])
    bot.PRODUCTS.pop("first")
    bot.api_product_mappings[bot.seller_api_mapping_key("gemini-api", "seller_2")]["enabled"] = False
    d = fd.layout(bot)
    flattened = [i for items in d["lists"].values() for i in items]
    assert "product:first" not in flattened
    assert draft_item("gemini-api", "seller_2") in flattened
    assert len(flattened) == len(set(flattened))


def test_draft_snapshot_roundtrip_and_reset_keeps_monotonic_revision(catalog):
    _, _ = catalog
    cid = fd.create_folder(bot, "Gemini", "✨")
    fd.move_products(bot, cid, ["product:first"])
    old = copy.deepcopy(bot.folder_design_draft)
    state = bot.build_state_snapshot()
    assert state["folder_design_draft"] == old
    assert fd.restore(json.loads(json.dumps(state["folder_design_draft"]))) == old
    old_revision = old["revision"]
    fd.reset_draft(bot, old_revision)
    assert cid not in fd.layout(bot)["folders"]
    assert fd.layout(bot)["revision"] == old_revision + 1
    with pytest.raises(fd.DraftError, match="changed"):
        fd.reset_draft(bot, old_revision)
    assert bot.PRODUCTS["first"]["category_id"] == bot.DEFAULT_CATEGORY_ID


def test_failed_persistence_restores_previous_draft(catalog):
    _, save = catalog
    before = snapshot_live()
    fd.edit_folder(bot, "codex", name="Draft name")
    old = copy.deepcopy(bot.folder_design_draft)
    save.side_effect = RuntimeError("offline database")
    with pytest.raises(fd.DraftError, match="Could not confirm"):
        fd.delete_folder(bot, "codex")
    assert bot.folder_design_draft == old
    assert snapshot_live() == before


def test_admin_panel_entry_and_create_name_custom_emoji(catalog):
    f, save = catalog
    assert key(bot.admin_categories_keyboard(), "Folder Management") == "fd:home"
    q = click(f, "fd:home")
    assert "FOLDER MANAGEMENT" in q.edit_message_text.await_args.kwargs["text"]
    q = click(f, key(current_keyboard(q), "Create Folder"))
    assert bot.user_state[f.user_id]["step"] == "folderdraft_name"
    u = text_update(f, "Gemini")
    asyncio.run(bot.handle_text(u, SimpleNamespace()))
    assert bot.user_state[f.user_id]["step"] == "folderdraft_newicon"
    u = text_update(f, sticker=SimpleNamespace(custom_emoji_id="987654321", emoji="✨"))
    assert asyncio.run(bot.handle_sticker(u, SimpleNamespace()))
    d = fd.layout(bot)
    cid = next(cid for cid, v in d["folders"].items() if v["name"] == "Gemini")
    assert d["folders"][cid]["icon_custom_emoji_id"] == "987654321"
    assert bot.user_state[f.user_id]["step"] == "folderdraft_home"
    assert "Add Products" in str(u.message.reply_text.await_args)
    save.assert_called_once()


def test_bulk_selection_across_pages_search_and_save(catalog):
    fixture, save = catalog
    for index in range(16):
        fixture.add_local(f"extra{index}", f"Product {index:02}", 1)
    before = snapshot_live()
    q = click(fixture, f"fd:add:{fd.token('codex')}")
    kb = current_keyboard(q)
    first = next(b for b in keyboard_buttons(kb) if b.callback_data.startswith("fd:select:"))
    q = click(fixture, first.callback_data)
    q = click(fixture, key(current_keyboard(q), "Next"))
    nxt = next(b for b in keyboard_buttons(current_keyboard(q)) if b.callback_data.startswith("fd:select:"))
    q = click(fixture, nxt.callback_data)
    q = click(fixture, key(current_keyboard(q), "Search"))
    u = text_update(fixture, "Product 15")
    asyncio.run(bot.handle_text(u, SimpleNamespace()))
    kb = u.message.reply_text.await_args.kwargs["reply_markup"]
    last = next(b for b in keyboard_buttons(kb) if b.callback_data.startswith("fd:select:"))
    q = click(fixture, last.callback_data)
    assert "Save Selected (3)" in str(current_keyboard(q).to_dict())
    assert not bot.folder_design_draft
    q = click(fixture, key(current_keyboard(q), "Save Selected"))
    assert len(fd.layout(bot)["lists"]["codex"]) == 4
    assert snapshot_live() == before
    save.assert_called_once()


def test_selection_rejects_stale_revision_and_unauthorized_or_group_access(catalog):
    f, save = catalog
    q = click(f, f"fd:add:{fd.token('codex')}")
    first = next(b for b in keyboard_buttons(current_keyboard(q)) if b.callback_data.startswith("fd:select:"))
    q = click(f, first.callback_data)
    stale = key(current_keyboard(q), "Save Selected")
    fd.edit_folder(bot, "codex", visible=False)
    before = copy.deepcopy(bot.folder_design_draft)
    q = click(f, stale)
    assert "expired" in q.edit_message_text.await_args.kwargs["text"]
    for kwargs in ({"uid": 999}, {"chat_type": "group"}, {"chat_id": 999}):
        denied = click(f, f"fd:visibility:{fd.token('codex')}", **kwargs)
        assert denied.answer.await_args.args[0] == "Admin access required."
        denied.edit_message_text.assert_not_awaited()
    assert bot.folder_design_draft == before
    assert save.call_count == 1


def test_preview_grid_callbacks_never_purchase_and_hidden_folders_omitted(catalog):
    f, _ = catalog
    for n in range(5):
        cid = fd.create_folder(bot, f"Brand {n}", "📁")
        f.add_local(f"brand{n}", f"Brand item {n}", 1)
        fd.move_products(bot, cid, [f"product:brand{n}"])
    fd.edit_folder(bot, "claude", visible=False)
    d = fd.layout(bot)
    _, kb = fd.preview_root(bot, d, f.user_id, 0)
    rows = kb.inline_keyboard
    assert [len(r) for r in rows[:3]] == [1, 3, 2]
    assert "ChatGPT Codex Token" in rows[0][0].text
    assert "Claude Token" not in str(kb.to_dict())
    assert all(b.callback_data.startswith("fd:") and len(b.callback_data.encode()) <= 64
               for b in keyboard_buttons(kb))
    _, kb = fd.preview_folder(bot, d, f.user_id, "codex", 0)
    buttons = keyboard_buttons(kb)
    assert buttons[0].callback_data == "fd:previewitem"
    assert "Local Codex" in buttons[0].text
    assert "$3.50" in buttons[0].text
    assert all(b.callback_data.startswith("fd:") for b in buttons)


def test_preview_custom_emoji_fallback_uses_normal_icon(catalog):
    f, _ = catalog
    d = fd.layout(bot)
    _, kb = fd.preview_root(bot, d, f.user_id, 0, custom=True)
    b = next(b for b in keyboard_buttons(kb) if "Claude" in b.text)
    assert b.to_dict().get("icon_custom_emoji_id") == "1234567890"
    _, plain = fd.preview_root(bot, d, f.user_id, 0, custom=False)
    b = next(b for b in keyboard_buttons(plain) if "Claude" in b.text)
    assert "✳️" in b.text
    assert "icon_custom_emoji_id" not in b.to_dict()


def test_legacy_category_deletion_rehomes_mapped_and_local_products(catalog):
    f, _ = catalog
    f.add_local("inclaude", "Local Claude", 1, category_id="claude")
    assert "Products: 2" in bot.render_admin_categories_list()
    query = callback_update(f, "category_confirm_delete_claude")
    with patch.object(bot, "ensure_user"), patch.object(bot, "send_inline_from_callback", new_callable=AsyncMock):
        asyncio.run(bot.handle_callback(query, SimpleNamespace()))
    assert "claude" not in bot.CATEGORIES
    mapping = bot.api_product_mappings[bot.seller_api_mapping_key("claude-api", "seller_3")]
    assert mapping["category_id"] == bot.DEFAULT_CATEGORY_ID
    assert bot.is_api_shop_mapping_visible(mapping)
    assert bot.PRODUCTS["inclaude"]["category_id"] == bot.DEFAULT_CATEGORY_ID


def test_live_root_keyboard_is_identical_after_draft_edits(catalog):
    f, _ = catalog
    before = bot.shop_categories_keyboard(f.user_id).to_dict()
    cid = fd.create_folder(bot, "Gemini", "✨")
    fd.move_products(bot, cid, ["product:first"])
    fd.edit_folder(bot, "codex", name="Renamed", visible=False)
    fd.move_folder(bot, cid, 1)
    assert bot.shop_categories_keyboard(f.user_id).to_dict() == before


def test_preview_retries_with_plain_keyboard_if_telegram_rejects_style(catalog):
    f, _ = catalog
    u = callback_update(f, "fd:preview:0")
    u.callback_query.edit_message_text.side_effect = [BadRequest("Invalid button icon"), None]
    asyncio.run(bot.handle_callback(u, SimpleNamespace()))
    first, second = u.callback_query.edit_message_text.await_args_list
    first_buttons = keyboard_buttons(first.kwargs["reply_markup"])
    second_buttons = keyboard_buttons(second.kwargs["reply_markup"])
    assert any(b.to_dict().get("icon_custom_emoji_id") for b in first_buttons)
    assert all(not b.to_dict().get("icon_custom_emoji_id") for b in second_buttons)
    u.callback_query.message.reply_text.assert_not_awaited()


def test_draft_persists_via_local_file_and_loads_on_restart(catalog, monkeypatch, tmp_path):
    # Use the real file-backed persistence path, not the mocked DB or a live DB.
    f, _ = catalog
    monkeypatch.setattr(bot, "save_bot_state_strict", REAL_STRICT_SAVE)
    monkeypatch.setattr(bot, "USE_DATABASE", False)
    monkeypatch.setattr(bot, "BOT_STATE_FILE", str(tmp_path / "bot_state.json"))
    cid = fd.create_folder(bot, "Gemini", "✨")
    fd.move_products(bot, cid, ["product:first", draft_item("gemini-api", "seller_2")])
    expected = copy.deepcopy(bot.folder_design_draft)
    written = json.loads((tmp_path / "bot_state.json").read_text())
    assert written["folder_design_draft"] == expected
    assert set(written["folder_design_draft"]["lists"][cid]) == {
        "product:first", draft_item("gemini-api", "seller_2")}
    assert written["PRODUCTS"]["first"]["category_id"] == bot.DEFAULT_CATEGORY_ID
    bot.folder_design_draft.clear()
    bot.load_bot_state()
    assert bot.folder_design_draft == expected
    assert bot.PRODUCTS["first"]["category_id"] == bot.DEFAULT_CATEGORY_ID
