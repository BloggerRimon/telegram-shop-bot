import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import bot


ORIGINAL_ROWS = [
    ["📦 Products", "📥 Stock"],
    ["🗂 Categories"],
    ["🎟 Promo Admin", "📦 Orders Admin"],
    ["💳 Deposits Admin", "👤 Users Admin"],
    ["💰 User Balance", "🔔 Notify Requests"],
    ["👑 Gold VIP", "⚡ Flash Deal"],
    ["👥 User Details", "📊 Analytics"],
    ["📊 Sales Reports"],
    ["🎨 Dashboard Emojis"],
    ["🔌 Seller APIs", "🔌 Seller API"],
    ["📢 Broadcast"],
    ["🚪 Exit Admin"],
]


def test_original_reply_keyboard_order_and_colors():
    payload = bot.admin_menu().to_dict()
    rows = payload["keyboard"]
    assert [[button["text"] for button in row] for row in rows] == ORIGINAL_ROWS
    assert payload["resize_keyboard"] is True
    assert rows[0][0]["style"] == "primary"
    assert rows[4][0]["style"] == "success"
    assert rows[-1][0]["style"] == "danger"
    assert all(set(button) == {"text", "style"} for row in rows for button in row)


def test_admin_command_and_every_original_text_route(monkeypatch):
    steps = (
        "admin_products", "admin_stock", "admin_categories", "promo_admin", "orders_admin",
        "deposits_admin", "users_admin", "balance_admin", "notify_requests_admin",
        "gold_vip_admin", "flash_deal_admin", "users_admin", "admin_main", "sales_reports_admin",
        "dashboard_emoji_admin", "seller_api_admin", "reseller_api_admin", "admin_broadcast_input", "main",
    )
    monkeypatch.setattr(bot, "is_admin", lambda uid: uid == 5)
    monkeypatch.setattr(bot, "ensure_user", lambda *args: None)
    monkeypatch.setattr(bot, "user_mode", {})
    monkeypatch.setattr(bot, "user_state", {})
    monkeypatch.setattr(bot, "admin_temp", {})
    monkeypatch.setattr(bot, "send_user_dashboard", AsyncMock())
    message = SimpleNamespace(reply_text=AsyncMock(), text="")
    update = SimpleNamespace(effective_user=SimpleNamespace(id=5), message=message,
                             effective_chat=SimpleNamespace(id=5, type="private"))
    context = SimpleNamespace(user_data={})

    async def exercise():
        await bot.admin_command(update, context)
        welcome = message.reply_text.await_args
        assert "SUPREME LEADER — ADMIN PANEL" in welcome.args[0]
        assert welcome.kwargs["reply_markup"].to_dict() == bot.admin_menu().to_dict()
        for label, step in zip((label for row in ORIGINAL_ROWS for label in row), steps, strict=True):
            bot.enter_admin_mode(5)
            message.reply_text.reset_mock()
            message.text = label
            await bot.handle_text(update, context)
            assert bot.user_state[5]["step"] == step, label
            if label == "🚪 Exit Admin":
                bot.send_user_dashboard.assert_awaited_once()
            else:
                message.reply_text.assert_awaited()

    asyncio.run(exercise())


def test_existing_inline_tool_callback_data_survives_styling():
    rows = bot.user_balance_admin_keyboard().to_dict()["inline_keyboard"]
    assert [row[0]["callback_data"] for row in rows] == ["balance_add", "balance_check", "balance_close"]
    assert rows[0][1]["callback_data"] == "balance_minus"
    assert [button["style"] for button in rows[0]] == ["success", "danger"]
    assert "style" not in rows[-1][0]
    assert not hasattr(bot, "handle_admin_design")
