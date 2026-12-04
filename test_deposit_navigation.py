"""Deposit entry points and back navigation without live payment calls."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

import binance_pay_ui
import bot


USER = 917001
UID = "381136562"
MENU = ["bpay:open", "dep_method_crypto", "bpay:history", "user_back_to_dashboard"]
AMOUNTS = ["dep_amt_5", "dep_amt_10", "dep_amt_15", "dep_amt_20", "dep_custom", "user_dashboard_topup"]


def buttons(keyboard):
    return [button.callback_data for row in keyboard.inline_keyboard for button in row]


@pytest.fixture
def flow(monkeypatch):
    user = SimpleNamespace(id=USER)
    message = SimpleNamespace(reply_text=AsyncMock(), chat_id=USER, message_id=10)
    monkeypatch.setattr(bot, "USE_DATABASE", True)
    monkeypatch.setattr(bot, "ensure_user", Mock())
    monkeypatch.setattr(bot, "enter_client_mode", Mock())
    monkeypatch.setattr(bot, "ensure_channel_access", AsyncMock(return_value=True))
    monkeypatch.setitem(bot.user_state, USER, {"step": "main"})
    monkeypatch.setitem(bot.user_mode, USER, "user")
    monkeypatch.setenv("BINANCE_PAY_RECEIVER_UID", UID)
    monkeypatch.setenv("BINANCE_PAY_RECEIVER_NAME", "SupremeLeaderShop")
    monkeypatch.setenv("BINANCE_PAY_ACCEPT_DEPOSITS", "1")
    monkeypatch.setenv("BINANCE_PAY_NEW_PAYMENTS", "0")
    monkeypatch.setenv("BINANCE_PAY_AUTO_CREDIT", "0")
    monkeypatch.setenv("BINANCE_PAY_API_KEY", "test-key")
    monkeypatch.setenv("BINANCE_PAY_API_SECRET", "test-secret")
    inline = AsyncMock()
    text = AsyncMock()
    dashboard = AsyncMock()
    monkeypatch.setattr(bot, "send_user_inline_with_style_fallback", inline)
    monkeypatch.setattr(bot, "send_user_inline_from_text_with_style_fallback", text)
    monkeypatch.setattr(bot, "edit_user_dashboard_panel", dashboard)

    async def click(data):
        query = SimpleNamespace(data=data, from_user=user, message=message, answer=AsyncMock())
        await bot.handle_callback(SimpleNamespace(callback_query=query), SimpleNamespace())

    async def type_text(value, command=False):
        message.text = value
        update = SimpleNamespace(effective_user=user, message=message, effective_chat=SimpleNamespace(id=USER))
        handler = bot.client_menu_command if command else bot.handle_text
        await handler(update, SimpleNamespace())

    return SimpleNamespace(click=click, type_text=type_text, inline=inline, text=text, dashboard=dashboard, message=message)


@pytest.mark.parametrize("entry", ["dashboard", "command", "reply_keyboard"])
def test_initial_deposit_entry_points_show_payment_methods(flow, entry):
    if entry == "dashboard":
        asyncio.run(flow.click("user_dashboard_topup"))
        send = flow.dashboard
    else:
        asyncio.run(flow.type_text("/topup" if entry == "command" else "💳 Top Up", command=entry == "command"))
        send = flow.text
    _, text, keyboard, *_ = send.await_args.args
    assert text == "💳 <b>DEPOSIT</b>\n\nChoose a payment method below."
    assert buttons(keyboard) == MENU
    assert bot.user_state[USER] == {"step": "deposit_menu"}


def test_crypto_fixed_amount_and_back_navigate_without_repeat_method_choice(flow, monkeypatch):
    create = Mock(return_value={"provider": "Cryptomus", "uuid": "mock-payment"})
    monkeypatch.setattr(bot, "create_gateway_payment", create)
    monkeypatch.setattr(bot, "render_gateway_payment_text", Mock(return_value="Payment instructions"))

    async def navigate():
        await flow.click("dep_method_crypto")
        assert buttons(flow.inline.await_args.args[2]) == AMOUNTS
        await flow.click("dep_amt_10")
        network_buttons = buttons(flow.inline.await_args.args[2])
        assert "dep_net_USDT_TRC20" in network_buttons
        assert not set(MENU[:3]).intersection(network_buttons)
        assert bot.user_state[USER] == {"step": "deposit_network", "amount": 10.0}
        await flow.click("dep_net_USDT_TRC20")
        create.assert_called_once_with(user_id=USER, kind="deposit", usd_amount=10.0,
                                       network_label="USDT (TRC20)", ref=f"deposit:{USER}:10.0")
        assert bot.user_state[USER]["step"] == "deposit_payment_ready"
        assert "cmpay:verify:mock-payment" in buttons(flow.inline.await_args.args[2])
        await flow.click("deppay_back_network")
        assert "dep_net_USDT_TRC20" in buttons(flow.inline.await_args.args[2])
        await flow.click("dep_back_method")
        assert buttons(flow.inline.await_args.args[2]) == AMOUNTS
        await flow.click("user_dashboard_topup")
        assert buttons(flow.dashboard.await_args.args[2]) == MENU

    asyncio.run(navigate())


def test_custom_amount_goes_directly_to_network_and_back_to_amounts(flow):
    async def navigate():
        await flow.click("dep_method_crypto")
        await flow.click("dep_custom")
        assert "dep_back" in buttons(flow.inline.await_args.args[2])
        await flow.type_text("bad amount")
        assert "Invalid amount" in flow.text.await_args.args[1]
        await flow.click("dep_back")
        assert buttons(flow.inline.await_args.args[2]) == AMOUNTS
        await flow.click("dep_custom")
        await flow.type_text("12.35")
        assert bot.user_state[USER] == {"step": "deposit_network", "amount": 12.35}
        assert "dep_net_USDT_TRC20" in buttons(flow.text.await_args.args[2])
        assert not set(MENU[:3]).intersection(buttons(flow.text.await_args.args[2]))
    asyncio.run(navigate())


def test_binance_opens_directly_with_paused_funding_and_history_and_cancel(flow, monkeypatch):
    monkeypatch.setattr(binance_pay_ui.store, "open_intent",
                        Mock(return_value={"id": 1, "receiver_uid": UID, "note": "private"}))
    remember = Mock()
    monkeypatch.setattr(binance_pay_ui.store, "remember_prompt", remember)
    order_id = "469385686578397184"
    claim = {"id": 1}
    submit = Mock(return_value=("submitted", claim))
    verify = AsyncMock(return_value={"status": "api_unavailable"})
    monkeypatch.setattr(binance_pay_ui.store, "submit", submit)
    monkeypatch.setattr(binance_pay_ui, "check_claim", verify)
    monkeypatch.setattr(binance_pay_ui.store, "history", Mock(return_value=[]))
    flow.message.reply_text.return_value = SimpleNamespace(message_id=17)

    async def navigate():
        await flow.click("bpay:open")
        call = flow.message.reply_text.await_args
        content = call.args[0]
        assert "SupremeLeaderShop" in content and UID in content
        assert "New payments are paused" in content and "18-digit Order ID" in content
        assert not any(item in content.lower() for item in (
            "min deposit", "max deposit", "minimum", "maximum", "private", "send usdt",
            "1233668018", "828543482",
        ))
        keyboard = call.kwargs["reply_markup"]
        assert buttons(keyboard) == [None, "bpay:cancel"]
        assert keyboard.inline_keyboard[0][0].to_dict()["copy_text"] == {"text": UID}
        assert bot.user_state[USER]["step"] == "binance_order"
        remember.assert_called_once_with(USER, 17, 1)
        await flow.type_text(order_id)
        submit.assert_called_once_with(1, USER, order_id)
        verify.assert_awaited_once_with(bot, claim, USER)
        await flow.click("bpay:cancel")
        call = flow.message.reply_text.await_args
        assert "Choose a payment method below." in call.args[0]
        assert buttons(call.kwargs["reply_markup"]) == MENU
        await flow.click("bpay:history")
        call = flow.message.reply_text.await_args
        assert "Binance Pay History" in call.args[0]
        assert buttons(call.kwargs["reply_markup"]) == ["user_dashboard_topup"]
        await flow.click("user_dashboard_topup")
        assert buttons(flow.dashboard.await_args.args[2]) == MENU

    asyncio.run(navigate())
