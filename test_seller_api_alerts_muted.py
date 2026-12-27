"""The owner muted only standalone low balance and refresh error Telegram notices."""
import ast
import asyncio
from pathlib import Path
from unittest.mock import AsyncMock, Mock
from datetime import datetime


def _functions(*names, extra=None):
    tree = ast.parse(Path(__file__).with_name("bot.py").read_text(encoding="utf-8"))
    selected = [n for n in tree.body if isinstance(n, ast.AsyncFunctionDef) and n.name in names]
    assert len(selected) == len(names)
    namespace = {"asyncio": asyncio, "datetime": datetime, **(extra or {})}
    exec(compile(ast.Module(body=selected, type_ignores=[]), "bot.py", "exec"), namespace)
    return namespace


def test_standalone_balance_alert_is_silent_for_every_seller():
    mute = _functions("maybe_notify_low_seller_api_balance")["maybe_notify_low_seller_api_balance"]
    bot = Mock(send_message=AsyncMock())
    for provider in ("default", "seller_2", "seller_3", "seller_4"):
        for balance in (None, 0, 1.84, 5, 20):
            assert asyncio.run(mute(bot, balance, provider)) is False
    bot.send_message.assert_not_awaited()


def test_standalone_refresh_error_alert_is_silent_for_every_seller():
    mute = _functions("maybe_notify_seller_api_refresh_error")["maybe_notify_seller_api_refresh_error"]
    bot = Mock(send_message=AsyncMock())
    for provider in ("default", "seller_2", "seller_3", "seller_4"):
        for error in ("Rate limit exceeded", "Balance: Rate limit exceeded", "Could not connect"):
            assert asyncio.run(mute(bot, error, provider)) is False
    bot.send_message.assert_not_awaited()


def test_auto_refresh_still_records_balance_errors_and_syncs_products():
    status = {"enabled": True}
    save = Mock()
    sync = Mock(return_value={"missing": 0, "restored": 0, "prices_updated": 0})
    state = {
        "seller_api_refresh_running": set(),
        "get_seller_api_provider_status": lambda provider_id: status,
        "fetch_buyer_api_products": Mock(return_value=([{"id": "p1"}], 1)),
        "fetch_buyer_api_balance": Mock(return_value={"balance": 0.01}),
        "_seller_api_balance_values": lambda data: (data["balance"], str(data["balance"])),
        "_seller_api_refresh_error_text": str,
        "sync_api_product_mapping_validity": sync,
        "ADMIN_IDS": [],
        "seller_api_browser_cache": {},
        "SELLER_API_BROWSER_CACHE_TTL_SECONDS": 60,
        "save_bot_state": save,
        "notify_admin_seller_api_refresh_changes": AsyncMock(),
    }
    ns = _functions("maybe_notify_low_seller_api_balance",
                    "maybe_notify_seller_api_refresh_error", "run_seller_api_refresh", extra=state)
    bot = Mock(send_message=AsyncMock())
    refresh = ns["run_seller_api_refresh"]
    result = asyncio.run(refresh(bot, source="auto", provider_id="seller_4"))
    assert result["success"] and status["last_balance"] == 0.01
    assert status["last_error"] is None
    sync.assert_called_once_with([{"id": "p1"}], allow_missing=True, provider_id="seller_4")
    save.assert_called_once()
    state["fetch_buyer_api_balance"].side_effect = RuntimeError("Rate limited")
    result = asyncio.run(refresh(bot, source="auto", provider_id="seller_4"))
    assert result["success"]
    assert status["last_balance"] is None
    assert status["last_error"] == "Balance: Rate limited"
    assert sync.call_count == 2
    assert save.call_count == 2
    bot.send_message.assert_not_awaited()
    # An inventory status change still triggers the separate existing alert.
    sync.return_value = {"missing": 1, "restored": 0, "prices_updated": 0}
    asyncio.run(refresh(bot, source="auto", provider_id="seller_4"))
    state["notify_admin_seller_api_refresh_changes"].assert_awaited_once()
