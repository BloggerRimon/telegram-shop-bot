"""Telegram entry points for Binance Pay in the existing wallet and admin menus."""
import asyncio
import logging
import os
from decimal import Decimal

from telegram import InlineKeyboardButton, InlineKeyboardMarkup
from telegram.error import TelegramError

import binance_pay as pay
import binance_pay_store as store


LOG = logging.getLogger(__name__)
USED = "❌ This Binance Pay Order ID has already been used."
PENDING = "⏳ Binance Pay verification pending. Your wallet has not been credited."
UNAVAILABLE = "Binance Pay deposits are currently unavailable."
STATUS = {
    "pending": "Pending Admin Review",
    "api_unavailable": "Pending Admin Review · API unavailable",
    "not_found": "Pending Admin Review · order not found",
    "history_incomplete": "Pending Admin Review · history incomplete",
    "ambiguous": "Pending Admin Review · ambiguous order",
    "payment_inconclusive": "Pending Admin Review · payment inconclusive",
    "ownership_pending": "Pending Admin Review · ownership unverified",
    "ownership_verified": "Pending Admin Review · ownership matched",
    "used": "Already credited",
    "credited": "Credited",
}


def customer_enabled(shop, user_id):
    return bool(shop.USE_DATABASE and pay.can_lookup() and (
        os.getenv("BINANCE_PAY_ACCEPT_DEPOSITS") == "1"
        or os.getenv("BINANCE_PAY_PILOT_TELEGRAM_ID") == str(user_id)
    ))


def deposit_keyboard(intent, submitting=False):
    rows = []
    if not submitting:
        rows = [
            [InlineKeyboardButton("📋 Copy Binance UID", api_kwargs={"copy_text": {"text": intent["receiver_uid"]}})],
            [InlineKeyboardButton("📋 Copy Payment Note", api_kwargs={"copy_text": {"text": intent["note"]}})],
            [InlineKeyboardButton("🔎 Submit Order ID", callback_data=f"bpay:submit:{intent['id']}")],
        ]
    rows += [
        [InlineKeyboardButton("📜 Binance Pay History", callback_data="bpay:history")],
        [InlineKeyboardButton("⬅️ Back", callback_data="user_dashboard_topup"),
         InlineKeyboardButton("🏠 Main Menu", callback_data="user_back_to_dashboard")],
    ]
    return InlineKeyboardMarkup(rows)


def describe(row, admin=False):
    credited = row.get("already_credited") or row["status"] in {"credited", "used"}
    status = "Already credited" if credited else STATUS.get(row["status"], "Pending Admin Review")
    text = f"{row['order_id']} · {status}"
    if row.get("amount") is not None:
        text += f" · {row['amount']:f} USDT"
    if admin:
        text += f"\nCustomer: {row['user_id']} · Claim: {row['id']}"
        if row.get("transaction_id"):
            text += f"\nTransaction: {row['transaction_id']} · Payer UID: {row['payer_uid']}"
        if row["status"] == "ownership_verified" and not row.get("payment_final"):
            text += "\nFinal status: API did not confirm completion"
        if row.get("checked_at"):
            text += f"\nLast checked: {row['checked_at'].isoformat(timespec='seconds')}"
    return text


async def review_panel(message, rows):
    buttons = [[InlineKeyboardButton(f"Recheck #{row['id']}", callback_data=f"bpay:retry:{row['id']}")]
               for row in rows if not row.get("already_credited")]
    buttons.append([InlineKeyboardButton("🔎 Search Order ID", callback_data="bpay:search")])
    buttons.append([InlineKeyboardButton("⬅️ Back", callback_data="deposits_back")])
    await message.reply_text(
        "Binance Pay reviews\n\n" + ("\n\n".join(describe(row, admin=True) for row in rows) if rows else "No claims found."),
        reply_markup=InlineKeyboardMarkup(buttons),
    )


def credit_if_active(shop, intent):
    if os.getenv("BINANCE_PAY_AUTO_CREDIT") != "1":
        return None
    if (intent["receiver_uid"] != pay.receiver_uid() or intent["status"] != "ownership_verified"
            or not intent["payment_final"]):
        return None
    amount = intent["amount"]
    if amount <= 0 or amount != amount.quantize(Decimal("0.01")):
        return None
    user_id = intent["user_id"]
    with shop.topup_credit_lock:
        before = shop.wallet_balance_usd(user_id)
        after = before + amount
        if after >= Decimal("1000000000000"):
            return None
        # Store the legacy JSON wallet boundary as before. Arithmetic and the
        # durable provider amount stay exact to the supported wallet precision.
        original = shop.user_wallet.get(user_id)
        shop.user_wallet[user_id] = float(after)
        tx = shop.add_transaction_record(user_id, "Deposit", float(amount), "Completed", {
            "provider": "Binance Pay", "order_id": intent["order_id"],
            "payment_id": intent["transaction_id"], "received_usdt": str(amount),
        })
        committed = False
        try:
            committed = store.commit_credit(intent, tx["id"], shop._json_safe(shop.build_state_snapshot()))
        finally:
            if not committed:
                if original is None:
                    shop.user_wallet.pop(user_id, None)
                else:
                    shop.user_wallet[user_id] = original
                shop.discard_wallet_records(user_id, tx)
        return (before, after) if committed else None


async def notify(bot, user_id, text):
    try:
        await bot.send_message(chat_id=user_id, text=text)
    except TelegramError as exc:
        LOG.warning("Binance Pay notification failed: %s", type(exc).__name__)


async def check_claim(shop, bot, claim):
    intent = await asyncio.to_thread(store.begin_check, claim["id"])
    if not intent:
        return None
    if intent["receiver_uid"] != pay.receiver_uid():
        result = pay.Verification("payment_inconclusive")
    else:
        result = await asyncio.to_thread(
            pay.lookup, intent["order_id"], intent["receiver_uid"], intent["note"],
            int(intent["created_at"].timestamp()) * 1000 + intent["created_at"].microsecond // 1000 + 1,
            int(intent["expires_at"].timestamp()) * 1000 + intent["expires_at"].microsecond // 1000,
        )
    saved = await asyncio.to_thread(store.finish_check, intent, result)
    if not saved:
        return None
    balances = credit_if_active(shop, saved)
    if balances:
        before, after = balances
        saved["status"] = "credited"
        summary = (f"Amount credited: {saved['amount']:f} USDT\n"
                   f"Order ID: {saved['order_id']}\nTransaction ID: {saved['transaction_id']}\n"
                   f"Previous balance: {before:.2f}\nNew balance: {after:.2f}")
        await notify(bot, saved["user_id"], f"✅ Binance Pay deposit successful\n\n{summary}")
        profile = shop.user_profiles.get(saved["user_id"], {})
        name = " ".join(str(profile.get(key) or "") for key in ("first_name", "last_name")).strip()
        username = profile.get("username") or "Unavailable"
        verified_at = saved["checked_at"].isoformat(timespec="seconds")
        for admin_id in shop.ADMIN_IDS:
            await notify(bot, admin_id, f"✅ Binance Pay payment verified\n"
                         f"Customer: {name or 'Unnamed'} ({saved['user_id']})\n"
                         f"Username: {username}\n{summary}\nVerified at: {verified_at}")
    elif intent["status"] == "pending" and saved["status"] != "used":
        for admin_id in shop.ADMIN_IDS:
            await notify(bot, admin_id, "⏳ Binance Pay verification pending\n\n" + describe(saved, admin=True))
    return saved


async def callback(shop, update, context, data):
    query = update.callback_query
    user_id = query.from_user.id
    message = query.message
    if getattr(message, "chat_id", None) != user_id:
        await message.reply_text("Open Binance Pay in a private chat with the bot.")
        return
    if data in {"bpay:admin", "bpay:search"} or data.startswith("bpay:retry:"):
        if not shop.is_admin(user_id) or not shop.USE_DATABASE:
            return
        if data == "bpay:search":
            shop.user_state[user_id] = {"step": "binance_admin_search"}
            await message.reply_text("Send the 18-digit Binance Pay Order ID.")
        elif data == "bpay:admin":
            await review_panel(message, await asyncio.to_thread(store.history))
        else:
            suffix = data.rsplit(":", 1)[1]
            if not suffix.isascii() or not suffix.isdecimal() or len(suffix) > 18:
                return
            claim_id = int(suffix)
            rows = await asyncio.to_thread(store.history, intent_id=claim_id)
            if rows and not rows[0]["already_credited"]:
                await check_claim(shop, context.bot, rows[0])
                rows = await asyncio.to_thread(store.history, intent_id=claim_id)
            await review_panel(message, rows)
        return
    if data == "bpay:history" and shop.USE_DATABASE:
        rows = await asyncio.to_thread(store.history, user_id=user_id)
        await message.reply_text("Binance Pay history\n\n" + ("\n".join(map(describe, rows)) or "No submitted payments."))
        return
    if not customer_enabled(shop, user_id):
        await message.reply_text(UNAVAILABLE, reply_markup=deposit_keyboard(None, submitting=True))
        return
    if not await shop.ensure_channel_access(update, context):
        return
    intent = await asyncio.to_thread(store.open_intent, user_id, pay.receiver_uid())
    if data.startswith("bpay:submit:"):
        if data != f"bpay:submit:{intent['id']}":
            await message.reply_text("This deposit request expired. Open Binance Pay again.")
            return
        shop.user_state[user_id] = {"step": "binance_order", "intent_id": intent["id"]}
        await message.reply_text("Send the 18-digit Binance Pay Order ID from your receipt.",
                                 reply_markup=deposit_keyboard(intent, submitting=True))
        return
    shop.user_state[user_id] = {"step": "binance_pay"}
    await message.reply_text(
        f"💛 Binance Pay · USDT\n\nBinance UID: {intent['receiver_uid']}\n"
        f"Payment note: {intent['note']}\n\n"
        "Send USDT using Binance Pay. Include the exact payment note shown above, "
        "then submit the Order ID from your receipt. Use this request within one hour. "
        "Payments may require admin review.",
        reply_markup=deposit_keyboard(intent),
    )


async def text_step(shop, update, context, state, text):
    user_id = update.effective_user.id
    message = update.message
    if getattr(message, "chat_id", None) != user_id:
        return
    if not pay.ORDER_ID.fullmatch(text):
        await message.reply_text("Enter exactly 18 digits from the Binance Pay Order ID.")
        return
    if state["step"] == "binance_admin_search":
        if shop.is_admin(user_id) and shop.USE_DATABASE:
            await review_panel(message, await asyncio.to_thread(store.history, order_id=text))
        return
    if not customer_enabled(shop, user_id):
        await message.reply_text(UNAVAILABLE)
        return
    result, claim = await asyncio.to_thread(store.submit, state["intent_id"], user_id, text)
    if result == "used":
        await message.reply_text(USED)
        return
    if result == "expired":
        await message.reply_text("This deposit request expired. Open Binance Pay again before paying. "
                                 "If you already paid, contact support with the Order ID.")
        return
    await message.reply_text(PENDING)
    checked = await check_claim(shop, context.bot, claim)
    if checked and checked["status"] == "used":
        await message.reply_text(USED)
