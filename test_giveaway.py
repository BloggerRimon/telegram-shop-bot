"""Numbered giveaway regressions using fake Telegram calls and disposable PostgreSQL."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from telegram.error import BadRequest, NetworkError

import bot
import database
import giveaway
import giveaway_store as store
from test_cryptomus_idempotency import pg  # noqa: F401


PRIZES = [f"test{number}@example.test | prize-{number}" for number in range(1, 21)]


@pytest.fixture
def giveaway_db(pg):
    giveaway.initialize(database)
    return database


def open_campaign(db):
    code = store.create(db, 5, PRIZES)
    assert store.begin_publication(db, code, -1000123)
    assert not store.begin_publication(db, code, -1000123)
    assert store.end_publication(db, code, 11)
    return code


def fill_entries(db, code, limit):
    for user_id in range(1, limit + 1):
        assert store.enter(db, code, user_id) == {"ticket": user_id}


def test_duplicate_stock_login_is_rejected_without_echoing_credentials():
    assert giveaway.parse_stock("\n".join(PRIZES), bot.parse_account_line) == PRIZES
    duplicate = PRIZES[:-1] + ["TEST1@example.test|other-secret"]
    with pytest.raises(ValueError, match="Line 20 repeats") as err:
        giveaway.parse_stock("\n".join(duplicate), bot.parse_account_line)
    assert "other-secret" not in str(err.value)


def test_concurrent_last_entries_freeze_one_draw(giveaway_db):
    code = open_campaign(giveaway_db)
    fill_entries(giveaway_db, code, 198)
    assert store.enter(giveaway_db, code, 42) == {"ticket": 42}
    assert store.winners(giveaway_db, code) == []
    with ThreadPoolExecutor(max_workers=8) as pool:
        entries = list(pool.map(lambda user_id: store.enter(giveaway_db, code, user_id), range(199, 223)))
    assert sorted(e["ticket"] for e in entries if e) == [199, 200]
    selected = store.winners(giveaway_db, code)
    assert len({row["ticket"] for row in selected}) == 20
    assert all(1 <= row["ticket"] <= 200 for row in selected)
    assert store.enter(giveaway_db, code, 1000) is None
    assert store.winners(giveaway_db, code) == selected
    assert store.personal_prize(giveaway_db, code, selected[0]["user_id"]) is None
    assert store.reserve_deliveries(giveaway_db) == []


def test_results_are_published_before_delivery_and_retry_preserves_assignments(giveaway_db):
    code = open_campaign(giveaway_db)
    fill_entries(giveaway_db, code, 200)
    selected = store.winners(giveaway_db, code)
    published = False
    attempted = 0

    async def edit(*args, **kwargs):
        nonlocal published
        if not published:
            raise NetworkError("temporary channel error")
        # Simulate restarting after the channel edit reached Telegram but before its DB acknowledgement.
        assert all(f"#{entry['ticket']:03d}" in args[0] for entry in selected)
        assert all(entry["delivered_at"] is None for entry in store.winners(giveaway_db, code))
        assert kwargs["reply_markup"] is None
        raise BadRequest("Message is not modified")

    async def send(user_id, text, **kwargs):
        nonlocal attempted
        assert published
        assert user_id in {entry["user_id"] for entry in selected}
        assert any(prize in text for prize in PRIZES)
        attempted += 1
        if attempted == 1:
            raise NetworkError("temporary delivery error")

    telegram = SimpleNamespace(edit_message_text=AsyncMock(side_effect=edit), send_message=AsyncMock(side_effect=send))
    context = SimpleNamespace(job=SimpleNamespace(data=giveaway_db), bot=telegram)
    asyncio.run(giveaway.run_queue(context))
    telegram.send_message.assert_not_awaited()
    assert store.campaigns(giveaway_db, code)[0]["result_error"] == "NetworkError"
    with giveaway_db.get_conn() as conn:
        conn.execute("UPDATE giveaway_campaigns SET result_attempt_at = NOW() WHERE code = %s", (code,))
    published = True
    asyncio.run(giveaway.run_queue(context))
    assert store.campaigns(giveaway_db, code)[0]["delivered"] == 19
    retry = next(entry for entry in store.winners(giveaway_db, code) if entry["delivery_error"])
    assignment = store.personal_prize(giveaway_db, code, retry["user_id"])
    assert assignment["prize"] in PRIZES
    assert store.personal_prize(giveaway_db, code, 201) is None
    with giveaway_db.get_conn() as conn:
        conn.execute("UPDATE giveaway_entries SET delivery_attempt_at = NOW() WHERE campaign_code = %s", (code,))
    asyncio.run(giveaway.run_queue(context))
    asyncio.run(giveaway.run_queue(context))
    assert store.campaigns(giveaway_db, code)[0]["delivered"] == 20
    assert attempted == 21
    assert store.personal_prize(giveaway_db, code, retry["user_id"]) == assignment


def test_shop_start_routes_giveaway_and_checks_membership(giveaway_db, monkeypatch):
    code = open_campaign(giveaway_db)
    monkeypatch.setattr(bot, "USE_DATABASE", True)
    monkeypatch.setattr(bot, "db", giveaway_db)
    monkeypatch.setattr(bot, "ensure_user", Mock())
    message = SimpleNamespace(reply_text=AsyncMock())
    update = SimpleNamespace(effective_user=SimpleNamespace(id=123), effective_chat=SimpleNamespace(type="private"),
                             effective_message=message, message=message)
    telegram = SimpleNamespace(get_chat_member=AsyncMock(return_value=SimpleNamespace(status="left")))
    context = SimpleNamespace(args=[f"{giveaway.START_PREFIX}{code}"], bot=telegram)
    asyncio.run(bot.start(update, context))
    assert store.campaigns(giveaway_db, code)[0]["entered"] == 0
    telegram.get_chat_member.return_value.status = "member"
    asyncio.run(bot.start(update, context))
    asyncio.run(bot.start(update, context))
    assert store.campaigns(giveaway_db, code)[0]["entered"] == 1
    assert "#001" in message.reply_text.await_args.args[0]


def test_concurrent_publish_sends_only_one_public_post(giveaway_db):
    code = store.create(giveaway_db, 5, PRIZES)
    shop = SimpleNamespace(db=giveaway_db, REQUIRED_CHANNEL_ID="@test_giveaway", _required_channel_chat_id=Mock())
    telegram = SimpleNamespace(
        id=2, username="TestBot", get_chat=AsyncMock(return_value=SimpleNamespace(type="channel", id=-1000123)),
        get_chat_member=AsyncMock(return_value=SimpleNamespace(can_post_messages=True)),
        send_message=AsyncMock(return_value=SimpleNamespace(message_id=11)),
    )

    async def publish_twice():
        await asyncio.gather(giveaway.publish(shop, telegram, code), giveaway.publish(shop, telegram, code))

    asyncio.run(publish_twice())
    telegram.send_message.assert_awaited_once()
    text = telegram.send_message.await_args.args[1]
    assert "Get My Number" in text and code in text and all(prize not in text for prize in PRIZES)
    assert store.campaigns(giveaway_db, code)[0]["state"] == "open"


def test_promo_admin_upload_creates_private_draft(giveaway_db, monkeypatch):
    monkeypatch.setattr(bot, "USE_DATABASE", True)
    monkeypatch.setattr(bot, "db", giveaway_db)
    admin = next(iter(bot.ADMIN_IDS))
    message = SimpleNamespace(text="\n".join(PRIZES), document=None, reply_text=AsyncMock())
    query = SimpleNamespace(from_user=SimpleNamespace(id=admin), data=f"{giveaway.ADMIN_PREFIX}upload",
                            message=message, answer=AsyncMock(), edit_message_text=AsyncMock())
    update = SimpleNamespace(effective_user=query.from_user, effective_chat=SimpleNamespace(type="private", id=admin),
                             effective_message=message, message=message, callback_query=query)
    context = SimpleNamespace(user_data={})
    assert any(button.callback_data == f"{giveaway.ADMIN_PREFIX}home"
               for row in bot.admin_promo_keyboard().inline_keyboard for button in row)
    asyncio.run(bot.handle_callback(update, context))
    assert context.user_data["giveaway_input"] == ("stock", None)
    asyncio.run(bot.handle_text(update, context))
    [draft] = store.campaigns(giveaway_db)
    assert draft["state"] == "draft"
    assert not any(prize in message.reply_text.await_args.args[0] for prize in PRIZES)
    assert "giveaway_input" not in context.user_data
