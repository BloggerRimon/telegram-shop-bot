"""Telegram entry, administration, announcement and prize delivery for the Muse draw."""

import asyncio
import logging
import re
from html import escape

from telegram import InlineKeyboardButton, InlineKeyboardMarkup
from telegram.error import BadRequest, Forbidden, RetryAfter, TelegramError

import giveaway_store as store


LOG = logging.getLogger(__name__)
TITLE = "Muse AI · 1B tokens"
START_PREFIX = "giveaway_"
ADMIN_PREFIX = "giveaway_admin:"
ENTRY_PREFIX = "giveaway_enter:"
CODE = re.compile(r"[0-9a-f]{16}\Z")
STOCK_LIMIT = 16_384


def initialize(db):
    with db.get_conn() as conn, conn.cursor() as cur:
        store.init_schema(cur)


def start_code(args):
    if not args or not args[0].startswith(START_PREFIX):
        return None
    code = args[0][len(START_PREFIX):]
    return code if CODE.fullmatch(code) else None


def parse_stock(text, parse_line):
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if len(lines) != store.PRIZE_COUNT:
        raise ValueError(f"Send exactly {store.PRIZE_COUNT} accounts, one per line.")
    identities = set()
    prizes = []
    for index, line in enumerate(lines, 1):
        if len(line) > 512 or any(ord(char) < 32 for char in line):
            raise ValueError(f"Line {index} must be a single stock item of up to 512 characters.")
        item = parse_line(line)
        if not item or ("|" in line and not all(part.strip() for part in line.split("|", 2)[:2])):
            raise ValueError(f"Line {index} is invalid. Use email|password or a standalone code or link.")
        identity = item["email"].casefold() if item.get("password") else item["raw_line"]
        if identity in identities:
            raise ValueError(f"Line {index} repeats a stock item. Every prize needs its own account or code.")
        identities.add(identity)
        prizes.append(item["raw_line"])
    return prizes


def entry_post(link=None):
    button = "🔥 Get My Number" if link is None else f'<a href="{link}">🔥 Get My Number</a>'
    return (
        "🔥 MUSE AI NUMBER DROP\n\n"
        f"{store.PRIZE_COUNT} free accounts · 1B tokens each\n\n"
        f"Tap {button} to enter. The first {store.ENTRY_LIMIT} entries get a ticket. "
        f"Once all tickets are taken, {store.PRIZE_COUNT} tickets will be drawn at random.\n\n"
        "One ticket per Telegram account. Winning numbers go here, then the shop bot sends each prize privately."
    )


def result_post(numbers):
    tickets = " · ".join(f"#{number:03d}" for number in numbers)
    return (
        "🎉 MUSE AI GIVEAWAY RESULTS\n\n"
        f"{store.PRIZE_COUNT} winners from {store.ENTRY_LIMIT} entries · 1B tokens per account\n\n"
        f"Winning tickets\n{tickets}\n\n"
        "The shop bot sends each winner their account privately."
    )


def admin_button(label, action):
    return InlineKeyboardButton(label, callback_data=f"{ADMIN_PREFIX}{action}")


async def admin_panel(shop, code=None):
    rows = await asyncio.to_thread(store.campaigns, shop.db, code)
    if code is None:
        buttons = [[admin_button("➕ Load 20 accounts", "upload")]]
        for row in rows:
            label = f"{row['code'][-6:]} · {row['state'].title()} · {row['entered']}/{store.ENTRY_LIMIT}"
            buttons.append([admin_button(label, f"show:{row['code']}")])
        buttons.append([InlineKeyboardButton("⬅️ Promo Admin", callback_data="promo_back")])
        return (
            f"🎁 {TITLE} Giveaway\n\n{store.ENTRY_LIMIT} numbered tickets. "
            f"{store.PRIZE_COUNT} random winners. Prizes are delivered privately.",
            InlineKeyboardMarkup(buttons),
        )
    if not rows:
        return "Giveaway not found.", InlineKeyboardMarkup([[admin_button("⬅️ Giveaways", "home")]])
    row = rows[0]
    body = [
        f"🎁 {TITLE} · {code[-6:]}", f"Status: {row['state'].title()}",
        f"Tickets: {row['entered']}/{store.ENTRY_LIMIT}",
        f"Prize messages sent: {row['delivered']}/{store.PRIZE_COUNT}",
    ]
    buttons = []
    if row["state"] == "draft":
        channel = shop.REQUIRED_CHANNEL_ID or "missing"
        body.append(f"Channel: {channel}")
        buttons.append([admin_button("📣 Publish in channel", f"publish:{code}")])
    elif row["state"] == "publishing":
        body.append("If the post is already in the channel, use Recover post. "
                    "Use Return to draft only after checking the channel for the original post.")
        buttons.append([admin_button("Recover post", f"recover:{code}"),
                        admin_button("Return to draft", f"reset:{code}")])
    if row["state"] in {"drawn", "announced"}:
        buttons.append([admin_button("🏆 Winning tickets", f"winners:{code}")])
    if row["result_error"]:
        body.append(f"Channel update issue: {row['result_error']}. The bot will retry.")
    if row["delivery_errors"]:
        body.append(f"Prize messages awaiting retry: {row['delivery_errors']}")
    buttons.extend([[admin_button("🔄 Refresh", f"show:{code}")], [admin_button("⬅️ Giveaways", "home")]])
    return "\n".join(body), InlineKeyboardMarkup(buttons)


async def publish(shop, bot, code):
    if not shop.REQUIRED_CHANNEL_ID:
        return "Set the shop's required channel before publishing."
    try:
        channel = await bot.get_chat(shop._required_channel_chat_id())
        member = await bot.get_chat_member(channel.id, bot.id)
    except TelegramError:
        return "The bot could not verify access to the configured channel."
    if channel.type != "channel" or not getattr(member, "can_post_messages", False):
        return "Give the bot permission to post in the configured Telegram channel."
    if not await asyncio.to_thread(store.begin_publication, shop.db, code, channel.id):
        return "This draft is already being published or has been published."
    link = f"https://t.me/{bot.username}?start={START_PREFIX}{code}"
    try:
        message = await bot.send_message(
            channel.id, entry_post(link), parse_mode="HTML", disable_web_page_preview=True,
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔥 Get My Number", url=link)]]),
        )
    except (BadRequest, Forbidden, RetryAfter):
        await asyncio.to_thread(store.end_publication, shop.db, code)
        return "Telegram declined the post. Check the bot's channel permissions and try again."
    except TelegramError:
        return "Telegram did not confirm publication. Check the channel, then use Recover post or Return to draft."
    if not await asyncio.to_thread(store.end_publication, shop.db, code, message.message_id):
        return "The channel post was sent. Reopen the giveaway to check whether entries are open."
    return "Giveaway published. Entries are open."


async def admin_callback(shop, update, context, data):
    query = update.callback_query
    if not shop.private_customer_admin(update):
        await query.answer("Admins only.", show_alert=True)
        return
    await query.answer()
    if not shop.USE_DATABASE:
        await query.message.reply_text("The giveaway needs the shop database.")
        return
    context.user_data.pop("giveaway_input", None)
    action, _, code = data.partition(":")
    if action == "home":
        text, keyboard = await admin_panel(shop)
    elif action == "upload":
        context.user_data["giveaway_input"] = ("stock", None)
        text = (
            f"Send exactly {store.PRIZE_COUNT} prize accounts here, one per line, as text or a UTF‑8 .txt file.\n"
            "Use email|password|optional note, a standalone code or a link.\n\n"
            "The bot will save a draft for you to review before publishing."
        )
        keyboard = InlineKeyboardMarkup([[admin_button("⬅️ Cancel", "home")]])
    elif not CODE.fullmatch(code):
        return
    elif action == "recover":
        context.user_data["giveaway_input"] = ("recover", code)
        text = "Forward the original giveaway post here so the bot can reopen its existing entry link."
        keyboard = InlineKeyboardMarkup([[admin_button("⬅️ Cancel", f"show:{code}")]])
    elif action == "winners":
        records = await asyncio.to_thread(store.winners, shop.db, code)
        text = "🏆 Winning tickets · times in UTC\n\n" + "\n".join(
            f"#{r['ticket']:03d} · {r['user_id']} · {r['entered_at']:%H:%M:%S} · "
            + ("Sent" if r['delivered_at'] else "Retry pending" if r['delivery_error'] else "Pending")
            for r in records
        )
        keyboard = InlineKeyboardMarkup([[admin_button("⬅️ Giveaway", f"show:{code}")]])
    else:
        notice = ""
        if action == "publish":
            notice = await publish(shop, context.bot, code)
        elif action == "reset":
            await asyncio.to_thread(store.end_publication, shop.db, code)
        elif action != "show":
            return
        text, keyboard = await admin_panel(shop, code)
        if notice:
            text = f"{notice}\n\n{text}"
    try:
        await query.edit_message_text(text, reply_markup=keyboard)
    except BadRequest as exc:
        if "message is not modified" not in str(exc).lower():
            raise


async def admin_input(shop, update, context):
    if not shop.private_customer_admin(update):
        return False
    pending = context.user_data.get("giveaway_input")
    if not pending:
        return False
    action, code = pending
    message = update.effective_message
    if message.text and any(
        message.text.strip() == button.text for row in shop.admin_menu().keyboard for button in row
    ):
        context.user_data.pop("giveaway_input", None)
        return False
    if action == "recover":
        rows = await asyncio.to_thread(store.campaigns, shop.db, code)
        origin = getattr(message, "forward_origin", None)
        channel_id = getattr(getattr(origin, "chat", None), "id", None)
        post_id = getattr(origin, "message_id", None)
        if not rows or rows[0]["state"] != "publishing" or not post_id or channel_id != rows[0]["channel_id"]:
            await message.reply_text("Forward the giveaway post from the configured channel.")
            return True
        link = f"https://t.me/{context.bot.username}?start={START_PREFIX}{code}"
        if message.text != entry_post() or not any(entity.url == link for entity in message.entities):
            await message.reply_text("This forwarded message does not match the giveaway announcement.")
            return True
        try:
            await context.bot.edit_message_reply_markup(
                channel_id, post_id,
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔥 Get My Number", url=link)]]),
            )
        except BadRequest as exc:
            if "message is not modified" not in str(exc).lower():
                await message.reply_text("The bot could not restore the entry button on this post.")
                return True
        await asyncio.to_thread(store.end_publication, shop.db, code, post_id)
    else:
        try:
            if message.document:
                doc = message.document
                if not (doc.file_name or "").lower().endswith(".txt") or (doc.file_size or 0) > STOCK_LIMIT:
                    raise ValueError("Send a .txt file smaller than 16 KB.")
                file = await doc.get_file()
                content = await file.download_as_bytearray()
                if len(content) > STOCK_LIMIT:
                    raise ValueError("Send a .txt file smaller than 16 KB.")
                text = content.decode("utf-8-sig")
            else:
                text = message.text or ""
            prizes = parse_stock(text, shop.parse_account_line)
        except UnicodeError:
            await message.reply_text("Save your stock file as UTF‑8, then upload it again.")
            return True
        except ValueError as exc:
            await message.reply_text(str(exc))
            return True
        except TelegramError:
            await message.reply_text("Could not download this file. Please upload it again.")
            return True
        code = await asyncio.to_thread(store.create, shop.db, update.effective_user.id, prizes)
    context.user_data.pop("giveaway_input", None)
    text, keyboard = await admin_panel(shop, code)
    await message.reply_text(text, reply_markup=keyboard)
    return True


def ticket_text(ticket):
    return f"🔥 You're in! Your ticket is #{ticket:03d}.\n\nResults will be announced in the channel after {store.ENTRY_LIMIT} people enter."


async def customer_entry(shop, update, context, code):
    message = update.effective_message
    if getattr(update.effective_chat, "type", None) != "private" or not CODE.fullmatch(code):
        return
    if not shop.USE_DATABASE:
        await message.reply_text("The giveaway is currently unavailable.")
        return
    user = update.effective_user
    current = await asyncio.to_thread(store.status, shop.db, code, user.id)
    if not current or current["state"] in {"draft", "publishing"}:
        await message.reply_text("This giveaway is not open yet.")
        return
    if current["ticket"] is not None:
        if current["state"] == "announced":
            prize = await asyncio.to_thread(store.personal_prize, shop.db, code, user.id)
            if prize:
                await send_prize(shop.db, context.bot, prize)
            else:
                await message.reply_text(f"Results are out. Ticket #{current['ticket']:03d} was not selected.")
        else:
            await message.reply_text(ticket_text(current["ticket"]))
        return
    if current["state"] != "open":
        await message.reply_text("All 200 tickets have been taken. See the channel for the winning numbers.")
        return
    try:
        member = await context.bot.get_chat_member(current["channel_id"], user.id)
    except TelegramError:
        await message.reply_text("Couldn't check your channel membership yet. Please try again.")
        return
    if member.status not in {"member", "administrator", "creator"}:
        buttons = [[InlineKeyboardButton("✅ Check again", callback_data=f"{ENTRY_PREFIX}{code}")]]
        if shop.REQUIRED_CHANNEL_URL:
            buttons.insert(0, [InlineKeyboardButton("📢 Join the channel", url=shop.REQUIRED_CHANNEL_URL)])
        await message.reply_text("Join the giveaway channel to get a ticket.", reply_markup=InlineKeyboardMarkup(buttons))
        return
    entry = await asyncio.to_thread(store.enter, shop.db, code, user.id)
    if entry is None:
        await message.reply_text("All 200 tickets have been taken. See the channel for the winning numbers.")
        return
    shop.ensure_user(user.id, user)
    await message.reply_text(ticket_text(entry["ticket"]))


def retry_seconds(error):
    if isinstance(error, RetryAfter):
        return max(5, int(error.retry_after) + 1)
    return 900 if isinstance(error, (BadRequest, Forbidden)) else 60


async def send_prize(db, bot, entry):
    try:
        await bot.send_message(
            entry["user_id"],
            f"🎉 <b>You won! Ticket #{entry['ticket']:03d}</b>\n{TITLE}\n\n<pre>{escape(entry['prize'])}</pre>",
            parse_mode="HTML", disable_web_page_preview=True,
        )
    except TelegramError as exc:
        await asyncio.to_thread(store.record_delivery, db, entry["campaign_code"], entry["user_id"],
                                type(exc).__name__, retry_seconds(exc))
        return isinstance(exc, RetryAfter)
    await asyncio.to_thread(store.record_delivery, db, entry["campaign_code"], entry["user_id"])
    return False


async def run_queue(context):
    db = context.job.data
    try:
        for campaign in await asyncio.to_thread(store.reserve_results, db):
            code = campaign["code"]
            numbers = [entry["ticket"] for entry in await asyncio.to_thread(store.winners, db, code)]
            try:
                await context.bot.edit_message_text(
                    result_post(numbers), chat_id=campaign["channel_id"], message_id=campaign["post_id"],
                    reply_markup=None,
                )
            except TelegramError as exc:
                if not isinstance(exc, BadRequest) or "message is not modified" not in str(exc).lower():
                    await asyncio.to_thread(store.record_result, db, code, type(exc).__name__, retry_seconds(exc))
                    if isinstance(exc, RetryAfter):
                        return
                    continue
            await asyncio.to_thread(store.record_result, db, code)
        for entry in await asyncio.to_thread(store.reserve_deliveries, db):
            if await send_prize(db, context.bot, entry):
                return
    except Exception as exc:
        LOG.warning("Giveaway queue could not complete: %s", type(exc).__name__)
