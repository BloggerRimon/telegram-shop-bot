"""Telegram entry points for Binance Pay in the existing wallet and admin menus."""
import asyncio
import logging
import os
from decimal import Decimal
from html import escape
import re

from telegram import InlineKeyboardButton, InlineKeyboardMarkup
from telegram.error import TelegramError

import binance_pay as pay
import binance_pay_store as store


LOG = logging.getLogger(__name__)
USED = "❌ This Binance Pay Order ID has already been used."
NOTE_CREDITED = "✅ This Binance Pay payment has already been credited."
PENDING = "⏳ Binance Pay verification pending. Your wallet has not been credited."
UNAVAILABLE = "Binance Pay deposits are currently unavailable."
STATUS = {
    "pending": "Pending Admin Review",
    "checking": "Pending Admin Review · check in progress",
    "late_payment": "Pending Admin Review · payment after intent expiry",
    "amount_mismatch": "Pending Admin Review · amount differs from request",
    "ownership_conflict": "Pending Admin Review · reference mismatch",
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


def receiver_name():
    name = os.getenv("BINANCE_PAY_RECEIVER_NAME", "").strip()
    return name if 0 < len(name) <= 64 and name.isprintable() else None


def customer_enabled(shop, user_id):
    return bool(shop.USE_DATABASE and pay.receiver_uid() and receiver_name() and (
        os.getenv("BINANCE_PAY_ACCEPT_DEPOSITS") == "1"
        or os.getenv("BINANCE_PAY_PILOT_TELEGRAM_ID") == str(user_id)
    ))


def payment_instructions_enabled():
    return os.getenv("BINANCE_PAY_NEW_PAYMENTS") == "1" and pay.can_lookup()


def automatic_credit_enabled():
    return store.signed_history_credit_enabled() or bool(
        os.getenv("BINANCE_PAY_AUTO_CREDIT") == "1"
        and os.getenv("BINANCE_PAY_NOTE_VERIFIED") == "1"
        and os.getenv("BINANCE_PAY_COMPLETION_VERIFIED") == "1"
        and payment_instructions_enabled()
    )


def deposit_keyboard(intent=None, submitting=False):
    buttons = []
    if intent and not submitting:
        buttons.append(InlineKeyboardButton(
            "📋 Copy UID", api_kwargs={"copy_text": {"text": intent["receiver_uid"]}},
        ))
    if intent and intent.get("expected_amount") is not None:
        intent_id = intent["id"]
        buttons.append(InlineKeyboardButton(
            "📋 Copy Note", api_kwargs={"copy_text": {"text": intent["note"]}},
        ))
        return InlineKeyboardMarkup([
            buttons,
            [InlineKeyboardButton("✅ Verify Payment", callback_data=f"bpay:verify:{intent_id}"),
             InlineKeyboardButton("❌ Cancel", callback_data=f"bpay:cancel:{intent_id}")],
        ])
    buttons.append(InlineKeyboardButton("❌ Cancel", callback_data="bpay:cancel"))
    return InlineKeyboardMarkup([buttons])


def choose_amount_keyboard():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton(f"{amount} USDT", callback_data=f"bpay:amount:{amount}") for amount in (5, 10)],
        [InlineKeyboardButton(f"{amount} USDT", callback_data=f"bpay:amount:{amount}") for amount in (15, 20)],
        [InlineKeyboardButton("✏️ Custom Amount", callback_data="bpay:custom"),
         InlineKeyboardButton("❌ Cancel", callback_data="bpay:cancel")],
    ])


def deposit_amount(text):
    if not re.fullmatch(r"[0-9]{1,12}(?:\.[0-9]{1,2})?", text):
        return None
    amount = Decimal(text)
    return amount if amount > 0 else None


def render_deposit(intent, name, accepting_payments):
    header = ("💛 <b>USDT Deposit via Binance Pay</b>\n\n"
              f"<b>Binance Name:</b> {escape(name)}\n"
              f"<b>Binance UID:</b> <code>{intent['receiver_uid']}</code>\n\n")
    if not accepting_payments:
        return (header + "<b>New payments are paused.</b>\n"
                "Already paid? Reply with your 18-digit Order ID for review.")
    amount = intent.get("expected_amount")
    if amount is not None:
        confirmation = "\n\n✅ Your wallet will be credited after successful verification." if automatic_credit_enabled() else ""
        return ("💛 <b>BINANCE PAY · USDT</b>\n\n"
                f"👤 <b>Receiver:</b> {escape(name)}\n"
                f"🆔 <b>Binance UID:</b> <code>{intent['receiver_uid']}</code>\n\n"
                f"💰 <b>Amount:</b> {amount:.2f} USDT\n"
                f"📝 <b>Payment Note:</b> <code>{intent['note']}</code>\n"
                "<b>Expiry:</b> 15 minutes from creation\n\n"
                "<b>How to Pay</b>\n"
                "1. Open Binance → Pay → Send.\n"
                "2. Enter the UID, exact amount and note.\n"
                "3. Pay in Binance. We’ll check for your payment automatically."
                + confirmation)
    return (header + f"<b>Note:</b> <code>{intent['note']}</code>\n\n"
            "Send USDT with this note. Then reply with your 18-digit Order ID.")


def admin_buttons(user_id, claim_id):
    return [
        [InlineKeyboardButton("👤 Customer Profile", callback_data=f"profile:{user_id}"),
         InlineKeyboardButton("📜 Deposit History", callback_data=f"bpay:adminhistory:{user_id}")],
        [InlineKeyboardButton("🔎 Review Claim", callback_data=f"bpay:retry:{claim_id}")],
    ]


def admin_notice(shop, row, balances=None):
    uid = row["user_id"]
    profile = shop.user_profiles.get(uid, {})
    name = " ".join(str(profile.get(key) or "") for key in ("first_name", "last_name")).strip()
    username = profile.get("username") or "Unavailable"
    heading = "✅ Binance Pay deposit confirmed" if balances else "⏳ Binance Pay · Pending Admin Review"
    proof = ("Completed: admin checked Binance receipt" if row.get("reviewed_by") else
             "Completed: API status" if row.get("payment_final") else "API completion unconfirmed")
    ownership = ("Verified by admin against receipt reference" if row.get("reviewed_by") else
                 "API reference matched" if row["status"] == "ownership_verified" else "Unverified")
    amount = f"{row['amount']:f} USDT" if row.get("amount") is not None else "Unverified"
    text = (f"{heading}\n\nCustomer: {name or 'Unnamed'} ({uid})\nUsername: {username}\n"
            f"Order ID: {row['order_id']}\nTransaction ID: {row.get('transaction_id') or 'Unverified'}\n"
            f"Amount: {amount}\nReceiver UID: {row['receiver_uid']}\n"
            f"Payer UID: {row.get('payer_uid') or 'Unverified'}\n"
            f"Payment: {proof}\nOwnership: {ownership}")
    if balances:
        before, after = balances
        text += (f"\nPrevious balance: {before:.2f}\nNew balance: {after:.2f}"
                 f"\nCredited at: {row['credited_at'].isoformat(timespec='seconds')}")
    return {"text": text, "buttons": [[b.to_dict() for b in line] for line in admin_buttons(uid, row["id"])]}


def success_notice(row, before, after):
    return {"text": ("✅ <b>BINANCE PAY DEPOSIT CONFIRMED</b>\n\n"
                     f"💰 Amount Credited: {row['amount']:.2f} USDT\n🧾 Order ID: {row['order_id']}\n"
                     f"💵 Previous Balance: {before:.2f}\n💚 New Balance: {after:.2f}\n\n"
                     "Thank you for choosing Supreme Leader Shop! 👑"), "parse_mode": "HTML"}


def describe(row, admin=False):
    credited = row.get("already_credited") or row["status"] in {"credited", "used"}
    status = "Already credited" if credited else STATUS.get(row["status"], "Pending Admin Review")
    if not admin and not credited and row.get("expected_amount") is not None and not row["order_id"]:
        status = {
            "awaiting_order": "Awaiting payment",
            "not_found": "Awaiting payment",
            "checking": "Checking payment",
            "api_unavailable": "Verification pending",
        }.get(row["status"], status)
    reference = row["order_id"] or f"Intent #{row['id']}"
    text = f"{reference} · {status}"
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
    buttons.extend([InlineKeyboardButton(f"Approve #{row['id']}", callback_data=f"bpay:approve:{row['id']}")]
                   for row in rows if not row.get("already_credited")
                   and row["status"] in {"ownership_verified", "ownership_pending"})
    buttons.append([InlineKeyboardButton("🔎 Search Order ID", callback_data="bpay:search")])
    buttons.append([InlineKeyboardButton("⬅️ Back", callback_data="deposits_back")])
    await message.reply_text(
        "Binance Pay reviews\n\n" + ("\n\n".join(describe(row, admin=True) for row in rows) if rows else "No claims found."),
        reply_markup=InlineKeyboardMarkup(buttons),
    )


def credit_if_active(shop, intent, *, reviewer=None, observed_note=None):
    pilot = reviewer is None and store.pilot_credit_eligible(intent)
    if reviewer is None and not (pilot or automatic_credit_enabled()):
        return None
    if intent["receiver_uid"] != pay.receiver_uid() or intent["status"] not in {"ownership_verified", "ownership_pending"}:
        return None
    if reviewer is None and (
        intent["status"] != "ownership_verified" or not (pilot or intent["payment_final"] or store.signed_history_credit_enabled())
        or intent.get("expected_amount") is None
        or intent["expected_amount"] != intent.get("amount")
    ):
        return None
    if reviewer is not None and (not shop.is_admin(reviewer) or reviewer == intent["user_id"]
                                 or not observed_note or not pay.hmac.compare_digest(observed_note, intent["note"])):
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
            "referral_verified_deposit": bool(reviewer is None and intent["status"] == "ownership_verified"
                                              and (intent["payment_final"] or store.signed_history_credit_enabled())),
        })
        def build_notifications(credited_at):
            notices = [(user_id, success_notice(intent, before, after))]
            details = admin_notice(shop, dict(intent, reviewed_by=reviewer, credited_at=credited_at), (before, after))
            notices.extend((admin_id, details) for admin_id in shop.ADMIN_IDS)
            return notices

        committed = False
        try:
            committed = store.commit_credit(
                intent, tx["id"], shop._json_safe(shop.build_state_snapshot()), reviewer=reviewer,
                observed_note=observed_note, build_notifications=build_notifications,
            )
        finally:
            if not committed:
                if original is None:
                    shop.user_wallet.pop(user_id, None)
                else:
                    shop.user_wallet[user_id] = original
                shop.discard_wallet_records(user_id, tx)
        if committed and hasattr(shop, "referral_sync_needed"):
            shop.referral_sync_needed.set()
        return (before, after) if committed else None


async def notification_job(context):
    for _ in range(10):
        notice = await asyncio.to_thread(store.take_notification)
        if notice is None:
            return
        payload = dict(notice["payload"])
        buttons = payload.pop("buttons", None)
        if buttons:
            payload["reply_markup"] = InlineKeyboardMarkup([
                [InlineKeyboardButton(**button) for button in line] for line in buttons
            ])
        delivered = False
        try:
            await context.bot.send_message(chat_id=notice["recipient"], **payload)
            delivered = True
        except TelegramError as exc:
            LOG.warning("Binance Pay notice needs review: %s", type(exc).__name__)
        finally:
            await asyncio.to_thread(store.mark_notification, notice, delivered)


async def retry_job(context):
    pilot = store.pilot_target()
    if pilot and not payment_instructions_enabled():
        claim = await asyncio.to_thread(store.customer_intent, *pilot)
        if claim and claim["status"] not in {"credited", "used", "cancelled"}:
            await check_claim(context.job.data, claim, pilot[0])
        return
    if not os.getenv("BINANCE_PAY_VERIFIER_URL") or not payment_instructions_enabled():
        return
    shop = context.job.data
    for claim in await asyncio.to_thread(store.retryable_checks):
        await check_claim(shop, claim)


async def check_claim(shop, claim, customer_id=None):
    intent = await asyncio.to_thread(store.begin_check, claim["id"], customer_id)
    if not intent:
        return None
    if intent["receiver_uid"] != pay.receiver_uid():
        result = pay.Verification("payment_inconclusive")
    elif (intent["order_id"] is None and not payment_instructions_enabled()
          and store.pilot_target() != (intent["user_id"], intent["id"])):
        result = pay.Verification("api_unavailable")
    else:
        order = intent["order_id"]
        if store.signed_history_credit_enabled() and intent.get("expected_amount") is not None:
            # Match all rows for the note so a supplied order cannot hide ambiguity.
            order = None
        result = await asyncio.to_thread(
            pay.lookup, order, intent["receiver_uid"], intent["note"],
            int(intent["created_at"].timestamp()) * 1000 + (intent["created_at"].microsecond + 999) // 1000,
            int(intent["expires_at"].timestamp()) * 1000 + intent["expires_at"].microsecond // 1000,
            intent.get("expected_amount"),
        )
    evidence = dict(intent, status=result.status, order_id=intent["order_id"] or result.order_id,
                    transaction_id=result.transaction_id,
                    amount=result.amount, payer_uid=result.payer_uid, payment_final=result.payment_final)
    notice = admin_notice(shop, evidence)
    saved = await asyncio.to_thread(store.finish_check, intent, result,
                                    [(admin_id, notice) for admin_id in shop.ADMIN_IDS]
                                    if evidence["order_id"] else [])
    if saved and credit_if_active(shop, saved):
        saved["status"] = "credited"
    return saved


async def callback(shop, update, context, data):
    query = update.callback_query
    user_id = query.from_user.id
    message = query.message
    if getattr(message, "chat_id", None) != user_id:
        await message.reply_text("Open Binance Pay in a private chat with the bot.")
        return
    if data == "bpay:cancel" or data.startswith("bpay:cancel:"):
        if shop.USE_DATABASE and re.fullmatch(r"bpay:cancel:[0-9]{1,18}", data):
            await asyncio.to_thread(store.close_intent, user_id, int(data.rsplit(":", 1)[1]))
        if shop.user_state.get(user_id, {}).get("step") in {"binance_order", "binance_amount", "binance_menu"}:
            shop.user_state[user_id] = {"step": "deposit_menu"}
        await message.reply_text(shop.render_deposit_text(user_id), parse_mode="HTML",
                                 reply_markup=shop.deposit_menu_keyboard(styled=False, user_id=user_id))
        return
    if data in {"bpay:admin", "bpay:search"} or data.startswith(("bpay:retry:", "bpay:approve:", "bpay:adminhistory:")):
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
            if data.startswith("bpay:adminhistory:"):
                await review_panel(message, await asyncio.to_thread(store.history, user_id=claim_id))
                return
            rows = await asyncio.to_thread(store.history, intent_id=claim_id)
            if data.startswith("bpay:approve:"):
                if not rows or rows[0]["already_credited"] or rows[0]["status"] not in {"ownership_verified", "ownership_pending"}:
                    await message.reply_text("This claim needs a successful API recheck before approval.")
                    return
                shop.user_state[user_id] = {"step": "binance_admin_approve", "intent_id": claim_id}
                await message.reply_text(
                    f"Open Binance Pay History for Order ID {rows[0]['order_id']}. Confirm it is completed "
                    "and matches the amount, currency and payer in this claim. Reply with the exact payment Note "
                    "visible on Binance's receipt. Your reply approves the wallet credit. "
                    "Do not use a customer-supplied reference or screenshot."
                )
                return
            if rows and not rows[0]["already_credited"]:
                await check_claim(shop, rows[0])
                rows = await asyncio.to_thread(store.history, intent_id=claim_id)
            await review_panel(message, rows)
        return
    if data in {"bpay:open", "dep_method_binance"} and payment_instructions_enabled() and customer_enabled(shop, user_id):
        if await shop.ensure_channel_access(update, context):
            shop.user_state[user_id] = {"step": "binance_menu"}
            await message.reply_text("💛 USDT Deposit via Binance Pay\n\nChoose an amount.",
                                     reply_markup=choose_amount_keyboard())
        return
    if data == "bpay:history" and shop.USE_DATABASE:
        rows = await asyncio.to_thread(store.history, user_id=user_id)
        await message.reply_text(
            "<b>📜 Binance Pay History</b>\n\n"
            + ("\n".join(escape(describe(row)) for row in rows) or "No submitted payments."),
            parse_mode="HTML",
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("⬅️ Back", callback_data="user_dashboard_topup")],
            ]),
        )
        return
    if not customer_enabled(shop, user_id):
        await message.reply_text(UNAVAILABLE, reply_markup=deposit_keyboard(None, submitting=True))
        return
    if not await shop.ensure_channel_access(update, context):
        return
    if re.fullmatch(r"bpay:verify:[0-9]{1,18}", data):
        intent = await asyncio.to_thread(store.customer_intent, user_id, int(data.rsplit(":", 1)[1]))
        if not intent or intent.get("expected_amount") is None:
            await message.reply_text("This Binance Pay request is unavailable.")
            return
        if intent["status"] in {"credited", "used"}:
            await message.reply_text(NOTE_CREDITED)
            return
        checked = await check_claim(shop, intent, user_id)
        if checked and checked["status"] in {"credited", "used"}:
            if checked["status"] == "used":
                await message.reply_text(NOTE_CREDITED)
            return
        await message.reply_text(
            PENDING + "\nWe’ll check again automatically.",
        )
        return
    if payment_instructions_enabled():
        if data == "bpay:custom":
            shop.user_state[user_id] = {"step": "binance_amount"}
            await message.reply_text("Enter the USDT amount, using up to two decimal places.",
                                     reply_markup=deposit_keyboard())
            return
        if data.startswith("bpay:amount:") and data.rsplit(":", 1)[1] in {"5", "10", "15", "20"}:
            await show_payment_intent(shop, message, user_id, Decimal(data.rsplit(":", 1)[1]))
            return
    intent = await asyncio.to_thread(store.open_intent, user_id, pay.receiver_uid())
    if data.startswith("bpay:submit:") and data != f"bpay:submit:{intent['id']}":
        await message.reply_text("This deposit request expired. Open Binance Pay again.")
        return
    shop.user_state[user_id] = {"step": "binance_order", "intent_id": intent["id"]}
    prompt = await message.reply_text(
        render_deposit(intent, receiver_name(), False), parse_mode="HTML",
        reply_markup=deposit_keyboard(intent),
    )
    await asyncio.to_thread(store.remember_prompt, user_id, prompt.message_id, intent["id"])


async def show_payment_intent(shop, message, user_id, amount):
    intent = await asyncio.to_thread(store.open_intent, user_id, pay.receiver_uid(), amount)
    shop.user_state[user_id] = {"step": "binance_menu"}
    await message.reply_text(render_deposit(intent, receiver_name(), True), parse_mode="HTML",
                             reply_markup=deposit_keyboard(intent))


async def text_step(shop, update, context, state, text):
    user_id = update.effective_user.id
    message = update.message
    if getattr(message, "chat_id", None) != user_id:
        return
    if state["step"] == "binance_amount":
        if not customer_enabled(shop, user_id) or not payment_instructions_enabled():
            await message.reply_text(UNAVAILABLE)
            return
        amount = deposit_amount(text)
        if amount is None:
            await message.reply_text("Enter a positive USDT amount with up to two decimal places.")
            return
        await show_payment_intent(shop, message, user_id, amount)
        return
    if state["step"] == "binance_admin_approve":
        if not shop.is_admin(user_id) or not shop.USE_DATABASE:
            return
        if not re.fullmatch(r"(?:[A-Z0-9]{8}|SL-[a-f0-9]{32})", text):
            await message.reply_text("Enter the exact Note from the completed Binance receipt.")
            return
        rows = await asyncio.to_thread(store.history, intent_id=state["intent_id"])
        if rows and rows[0]["already_credited"]:
            await message.reply_text(USED)
            return
        if rows and credit_if_active(shop, rows[0], reviewer=user_id, observed_note=text):
            shop.user_state[user_id] = {"step": "deposits_admin"}
            await message.reply_text("✅ Binance Pay deposit credited.")
        else:
            await message.reply_text("No credit applied. Check the official receipt and recheck the claim if needed.")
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
    checked = await check_claim(shop, claim, user_id)
    if checked and checked["status"] == "used":
        await message.reply_text(USED)


async def replied_intent(shop, message, user_id):
    reply = message.reply_to_message
    if (not shop.USE_DATABASE or message.chat_id != user_id
            or not (reply.text or "").startswith("💛 USDT Deposit via Binance Pay")):
        return None
    return await asyncio.to_thread(store.prompt_intent, user_id, reply.message_id)
