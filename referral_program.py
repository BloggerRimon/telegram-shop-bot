"""Referral lifecycle and Telegram screens using the bot's existing wallet commit."""
from collections import Counter
from copy import deepcopy
from datetime import datetime, timezone
from html import escape
from urllib.parse import urlencode
import asyncio
import re

from telegram import InlineKeyboardButton, InlineKeyboardMarkup

import referrals

PAGE_SIZE = 8


def now():
    return datetime.now(timezone.utc).isoformat()


def money(amount):
    return f"${referrals.dollars(amount):.2f}"


def known_customer(shop, user_id):
    return any(user_id in group for group in (shop.all_users, shop.user_profiles, shop.user_wallet))


def capture(shop, update, args):
    if not shop.USE_DATABASE or not args or getattr(getattr(update, "effective_chat", None), "type", None) != "private":
        return
    buyer = update.effective_user.id
    referrer = referrals.referral_id(args[0])
    if referrer is None or referrer == buyer:
        return
    with shop.topup_credit_lock:
        key = str(buyer)
        if key in shop.referral_records or known_customer(shop, buyer) or not known_customer(shop, referrer):
            return
        shop.referral_records[key] = {"buyer": buyer, "referrer": referrer, "started_at": now(), "eligible": 0}
        try:
            shop.save_bot_state_strict()
        except Exception:
            shop.referral_records.pop(key, None)
            print("Referral attribution could not be saved", flush=True)


def register(shop, user_id):
    with shop.topup_credit_lock:
        record = shop.referral_records.get(str(user_id))
        if not record or record.get("joined_at"):
            return
        record["joined_at"] = now()
        try:
            shop.save_bot_state_strict()
        except Exception:
            record.pop("joined_at", None)
            print("Referral registration could not be saved", flush=True)


def update_progress(record, progress):
    prior = record.get("evidence", {})
    history = record.setdefault("history", [])
    for key, event in progress["evidence"].items():
        if prior.get(key) != event:
            history.append(dict(event, key=key, recorded_at=now()))
    if bool(record.get("review")) != progress["review"]:
        history.append({"type": "Funding review", "recorded_at": now(),
                        "status": "Wallet evidence does not balance" if progress["review"] else "Cleared"})
    record.update(progress)


def settle(shop, record, action):
    """Store the unique payment key, wallet change and referral audit in one transaction."""
    buyer, referrer = record["buyer"], record["referrer"]
    related = {str(buyer): deepcopy(record)}
    before = shop.wallet_balance_usd(referrer)
    tx = None
    try:
        if action == "award":
            remaining = referrals.REWARD
            offsets = {}
            for key, previous in shop.referral_records.items():
                reversal = previous.get("reversal") or {}
                debt = reversal.get("outstanding", 0)
                if previous["referrer"] != referrer or not debt or not remaining:
                    continue
                related[key] = deepcopy(previous)
                applied = min(debt, remaining)
                reversal["outstanding"] -= applied
                remaining -= applied
                offsets[key] = applied
            amount = remaining
            record["award"] = {"at": now(), "amount": referrals.REWARD, "credited": amount, "offsets": offsets,
                               "order_id": record.get("qualifying_order_id")}
            entry = record["award"]
            kind = "Referral Reward"
        else:
            award = record["award"]
            for key, applied in award.get("offsets", {}).items():
                previous = shop.referral_records[key]
                related[key] = deepcopy(previous)
                previous["reversal"]["outstanding"] += applied
            recover = referrals.recoverable_reward(award, shop.user_transactions.get(referrer, ()), before)
            amount = -recover
            record["reversal"] = {"at": now(), "amount": referrals.REWARD, "recovered": recover,
                                  "outstanding": award.get("credited", 0) - recover}
            entry = record["reversal"]
            kind = "Referral Reversal"
        after = before + shop.wallet_usd(referrals.dollars(abs(amount))) * (1 if amount >= 0 else -1)
        entry.update(balance_before=float(before), balance_after=float(after))
        if amount:
            shop.user_wallet[referrer] = float(after)
            shop.user_transactions.setdefault(referrer, [])
            tx = shop.add_transaction_record(referrer, kind, referrals.dollars(abs(amount)), "Completed", {
                "invitee_id": buyer, "order_id": record["award"].get("order_id"), "referral_operation": f"referral:{action}:{buyer}",
                "wallet_balance_before": float(before), "wallet_balance_after": float(after),
            })
            entry["tx_id"] = tx["id"]
        if not shop.db.save_wallet_operation(f"referral:{action}:{buyer}", shop._json_safe(shop.build_state_snapshot())):
            raise RuntimeError("Referral wallet operation already exists")
    except Exception:
        shop.referral_records.update(related)
        if tx is not None:
            shop.user_wallet[referrer] = float(before)
            shop.discard_wallet_records(referrer, tx)
        raise


def reconcile(shop):
    if not shop.USE_DATABASE or not shop.referral_records:
        return []
    with shop.topup_credit_lock:
        eligible_buyers = {r["buyer"] for r in shop.referral_records.values() if r.get("joined_at")}
        orders = {str(o["id"]): o for o in shop.all_orders if o.get("user_id") in eligible_buyers}
        notices = []
        for key in tuple(shop.referral_records):
            record = shop.referral_records[key]
            buyer = record["buyer"]
            if not record.get("joined_at"):
                continue
            progress = referrals.wallet_progress(shop.user_transactions.get(buyer, ()), orders,
                                                  shop.jero_orders, shop.user_wallet.get(buyer, 0))
            changed = any(record.get(field) != value for field, value in progress.items())
            previous = deepcopy(record) if changed else None
            try:
                if changed:
                    update_progress(record, progress)
                eligible = progress["eligible"] >= referrals.THRESHOLD
                if not progress["review"] and eligible and not record.get("award"):
                    settle(shop, record, "award")
                elif not progress["review"] and not eligible and record.get("award") and not record.get("reversal"):
                    settle(shop, record, "reverse")
                elif changed:
                    shop.db.save_state(shop._json_safe(shop.build_state_snapshot()))
            except Exception:
                if previous is not None:
                    shop.referral_records[key] = previous
                raise
            award = record.get("award") or {}
            if award.get("credited") and not award.get("notice_attempted") and not record.get("reversal"):
                notices.append((key, record["referrer"], award["credited"]))
        return notices


def claim_notice(shop, key):
    with shop.topup_credit_lock:
        record = shop.referral_records.get(key) or {}
        award = record.get("award") or {}
        if award.get("notice_attempted") or record.get("reversal") or not award.get("credited"):
            return False
        award["notice_attempted"] = now()
        try:
            shop.save_bot_state_strict()
        except Exception:
            award.pop("notice_attempted", None)
            raise
        return True


async def job(shop, context):
    if not shop.referral_sync_needed.is_set():
        return
    shop.referral_sync_needed.clear()
    try:
        notices = await asyncio.to_thread(reconcile, shop)
        for key, referrer, credited in notices:
            if not await asyncio.to_thread(claim_notice, shop, key):
                continue
            try:
                await context.bot.send_message(referrer, f"🎉 Referral Reward: {money(credited)} was added to your wallet.")
            except Exception as exc:
                print(f"Referral reward notification failed: {type(exc).__name__}", flush=True)
    except Exception as exc:
        shop.referral_sync_needed.set()
        print(f"Referral reconciliation will retry: {type(exc).__name__}", flush=True)


def link(shop, user_id):
    return f"https://t.me/{shop.BOT_USERNAME}?start=ref_{user_id}"


def customer_panel(shop, user_id):
    if not shop.USE_DATABASE:
        return "👥 Referral tracking is temporarily unavailable."
    with shop.topup_credit_lock:
        records = [r for r in shop.referral_records.values() if r["referrer"] == user_id and r.get("joined_at")]
        in_progress = sum(not r.get("award") for r in records)
        earned = sum((r.get("award") or {}).get("credited", 0) for r in records if not r.get("reversal"))
    return ("👥 <b>Refer &amp; Earn</b>\n\nInvite a friend. When they spend a total of $10 from verified deposits "
            "on completed orders, you get $1 added to your bot wallet.\n\n"
            f"🔗 {escape(link(shop, user_id))}\n"
            f"Joined: <b>{len(records)}</b>\nIn progress: <b>{in_progress}</b>\nEarned: <b>{money(earned)}</b>")


def customer_keyboard(shop, user_id):
    rows = []
    if shop.USE_DATABASE:
        share = "https://t.me/share/url?" + urlencode({"url": link(shop, user_id)})
        rows.append([InlineKeyboardButton("🔗 Share Link", url=share)])
    return InlineKeyboardMarkup(rows + list(shop.user_dashboard_back_keyboard(user_id).inline_keyboard))


def button(text, callback):
    return InlineKeyboardButton(text, callback_data=f"refprog:{callback}")


def matches(record, term):
    if not term or term in {str(record["buyer"]), str(record["referrer"])}:
        return True
    payment = (record.get("award") or {}).get("tx_id")
    if payment and term in {str(payment), f"tx-{payment}"}:
        return True
    return any(term in {str(e.get("order_id") or ""), f"#{e.get('order_id')}",
                       *(ref.casefold() for ref in e.get("refs", ())) }
               for e in record.get("evidence", {}).values())


def list_panel(shop, term="", page=0):
    with shop.topup_credit_lock:
        records = sorted(shop.referral_records.values(), key=lambda r: r["started_at"], reverse=True)
        counts = Counter(referrals.status(r) for r in records)
        credited = sum((r.get("award") or {}).get("credited", 0) for r in records)
        recovered = sum((r.get("reversal") or {}).get("recovered", 0) for r in records)
        summary = ["<b>Referral Program</b>", f"Joined: {sum(bool(r.get('joined_at')) for r in records)}",
                   *(f"{name}: {n}" for name, n in sorted(counts.items())),
                   f"Wallet credits: {money(credited)} · Recovered: {money(recovered)}"]
        if term:
            summary.append(f"Search: <code>{escape(term)}</code>")
        selected = [r for r in records if matches(r, term)]
        page = min(page, max(0, (len(selected) - 1) // PAGE_SIZE))
        rows = [[button(f"{r['buyer']} · {money(r.get('eligible', 0))} / $10 · {referrals.status(r)}", f"detail:{r['buyer']}:0")]
                for r in selected[page * PAGE_SIZE:(page + 1) * PAGE_SIZE]]
    rows.append([button("Search", "search"), button("All Referrals", "home")])
    navigation = []
    if page:
        navigation.append(button("⬅️ Previous", f"page:{page - 1}"))
    if (page + 1) * PAGE_SIZE < len(selected):
        navigation.append(button("Next ➡️", f"page:{page + 1}"))
    if navigation:
        rows.append(navigation)
    rows.append([InlineKeyboardButton("⬅️ Promo Admin", callback_data="promo_back")])
    return "\n".join(summary), InlineKeyboardMarkup(rows)


def detail_panel(shop, buyer, page):
    with shop.topup_credit_lock:
        record = deepcopy(shop.referral_records.get(str(buyer)))
    if not record:
        return "Referral not found.", InlineKeyboardMarkup([[button("⬅️ Referral Program", "page:0")]])
    rows = [[button("⬅️ Referral Program", "page:0")]]
    lines = [f"<b>Referral · {buyer}</b>", f"Referrer: <code>{record['referrer']}</code>",
             f"Started: {referrals.stamp(record['started_at'])}", f"Joined: {referrals.stamp(record.get('joined_at'))}",
             f"Progress: <b>{money(record.get('eligible', 0))} / $10.00</b> · {referrals.status(record)}",
             f"Remaining: {money(max(0, referrals.THRESHOLD - record.get('eligible', 0)))}"]
    for key in ("award", "reversal"):
        entry = record.get(key)
        if entry:
            lines.append(f"{key.title()} · {referrals.stamp(entry['at'])} · TX {entry.get('tx_id', '—')}\n"
                         f"Wallet: {money(referrals.cents(entry['balance_before']))} → {money(referrals.cents(entry['balance_after']))}")
            if entry.get("order_id"):
                lines.append(f"Qualifying order: #{entry['order_id']}")
            if key == "reversal":
                lines.append(f"Outstanding reversal: {money(entry['outstanding'])}")
            elif entry.get("offsets"):
                lines.append(f"Applied to prior reversals: {money(sum(entry['offsets'].values()))}")
    history = list(reversed(record.get("history", ())))
    page = min(page, max(0, (len(history) - 1) // 5))
    for event in history[page * 5:(page + 1) * 5]:
        label = str(event.get("type", "Event"))
        if event.get("order_id"):
            label += f" #{event['order_id']}"
        refs = ", ".join(event.get("refs", ()))[:150]
        lines.append(f"\n<b>{escape(label)}</b> · {escape(str(event.get('status', '')))}\n"
                     f"{referrals.stamp(event.get('at') or event.get('recorded_at'))}")
        if "amount" in event:
            eligible = event.get("eligible", 0)
            lines.append(f"Amount: {money(event['amount'])} · Eligible: {'−' if eligible < 0 else ''}{money(abs(eligible))}")
        if event.get("product"):
            lines.append(f"Product: {escape(event['product'])}")
        if refs:
            lines.append(f"Reference: <code>{escape(refs)}</code>")
        if event.get("actor"):
            lines.append(f"Admin: <code>{escape(str(event['actor']))}</code>")
    navigation = []
    if page:
        navigation.append(button("⬅️ Previous", f"detail:{buyer}:{page - 1}"))
    if (page + 1) * 5 < len(history):
        navigation.append(button("Next ➡️", f"detail:{buyer}:{page + 1}"))
    if navigation:
        rows.insert(0, navigation)
    return "\n".join(lines), InlineKeyboardMarkup(rows)


async def admin_callback(shop, update, context, data):
    query = update.callback_query
    if not shop.private_customer_admin(update):
        await query.answer("Admin access is restricted.", show_alert=True)
        return
    await query.answer()
    context.user_data.pop("referral_search_input", None)
    if data == "home":
        context.user_data.pop("referral_search_term", None)
    if data == "search":
        context.user_data["referral_search_input"] = True
        await shop.send_inline_from_callback(query, "Send a Telegram ID, order ID, payment reference, or reward transaction ID.",
                                             InlineKeyboardMarkup([[button("⬅️ Back", "home")]]))
        return
    detail = re.fullmatch(r"detail:([1-9][0-9]{0,15}):([0-9]{1,8})", data)
    page = re.fullmatch(r"page:([0-9]{1,8})", data)
    if detail:
        body, keyboard = detail_panel(shop, *map(int, detail.groups()))
    else:
        body, keyboard = list_panel(shop, context.user_data.get("referral_search_term", ""), int(page[1]) if page else 0)
    await shop.send_inline_from_callback(query, body, keyboard)
