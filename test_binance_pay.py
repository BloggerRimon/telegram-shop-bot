import asyncio
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

import binance_pay as pay
import binance_pay_store as store
import binance_pay_ui as ui
import binance_pay_verifier as verifier
import database
from test_cryptomus_idempotency import pg  # Disposable schema fixture.


ORDER = "180000000000000015"
OTHER_ORDER = "180000000000000016"
RECEIVER = "123456789"
NOTE = "AKCTGS13"
TX = "P_A234TEST67890"


def history():
    return {"success": True, "code": "000000", "data": [{
        "orderId": int(ORDER), "transactionId": TX, "orderType": "C2C", "currency": "USDT",
        "status": "COMPLETED", "amount": "1.25", "totalPaymentFee": "0", "transactionTime": 2000, "note": NOTE,
        "receiverInfo": {"binanceId": int(RECEIVER)}, "payerInfo": {"binanceId": 123456788},
    }]}


def validate(payload):
    return pay.validate_history(payload, ORDER, RECEIVER, NOTE, 1000, 3000, 4000)


def test_exact_large_order_id_and_amount():
    actual = validate(history())
    assert actual == pay.Verification("ownership_verified", TX, Decimal("1.25"), "123456788", 2000, True, True)


@pytest.mark.parametrize("changes,status", [
    ({"orderId": float(ORDER)}, "history_incomplete"),
    ({"orderId": OTHER_ORDER}, "not_found"),
    ({"receiverInfo": {"binanceId": "123456788"}}, "payment_inconclusive"),
    ({"currency": "USDC"}, "payment_inconclusive"),
    ({"amount": "-1.25"}, "payment_inconclusive"),
    ({"amount": "NaN"}, "payment_inconclusive"),
    ({"totalPaymentFee": "0.01"}, "payment_inconclusive"),
    ({"transactionId": None}, "payment_inconclusive"),
    ({"status": "PENDING"}, "payment_inconclusive"),
    ({"status": {}}, "payment_inconclusive"),
    ({"payerInfo": {}}, "payment_inconclusive"),
    ({"note": "copied receipt order"}, "ownership_conflict"),
    ({"note": "é"}, "ownership_conflict"),
    ({"transactionTime": 999}, "ownership_conflict"),
])
def test_verification_fails_closed(changes, status):
    payload = history()
    payload["data"][0].update(changes)
    actual = validate(payload)
    assert actual.status == status
    assert not actual.ownership_verified


def test_history_without_explicit_finality_remains_review_only(monkeypatch):
    payload = history()
    del payload["data"][0]["status"]
    result = validate(payload)
    assert result.ownership_verified and not result.payment_final
    monkeypatch.setenv("BINANCE_PAY_AUTO_CREDIT", "1")
    monkeypatch.setenv("BINANCE_PAY_RECEIVER_UID", RECEIVER)
    assert ui.credit_if_active(SimpleNamespace(), {
        "receiver_uid": RECEIVER, "status": result.status, "payment_final": result.payment_final,
    }) is None


def test_ambiguous_and_unknown_history():
    payload = history()
    payload["data"].append(deepcopy(payload["data"][0]))
    assert validate(payload).status == "ambiguous"
    payload["data"] = [{"orderId": OTHER_ORDER}] * 100
    assert validate(payload).status == "history_incomplete"
    del payload["data"][0]["orderId"]
    assert validate(payload).status == "history_incomplete"


def test_api_signing_and_timeout(monkeypatch):
    monkeypatch.setenv("BINANCE_PAY_RECEIVER_UID", RECEIVER)
    monkeypatch.setenv("BINANCE_PAY_API_KEY", "test-id")
    monkeypatch.setenv("BINANCE_PAY_API_SECRET", "test-secret")
    monkeypatch.setattr(pay, "time", lambda: 4)
    clock = Mock(status_code=200, json=lambda: {"serverTime": 4000})
    response = Mock(status_code=200, json=history)
    get = Mock(side_effect=[clock, response, pay.requests.Timeout()])
    monkeypatch.setattr(pay.requests, "get", get)
    assert pay.lookup(ORDER, RECEIVER, NOTE, 1000, 3000).ownership_verified
    args, kwargs = get.call_args.args, get.call_args.kwargs
    assert "/sapi/v1/pay/transactions?" in args[0] and "&signature=" in args[0]
    assert kwargs["headers"] == {"X-MBX-APIKEY": "test-id"}
    assert pay.lookup(ORDER, RECEIVER, NOTE, 1000, 3000).status == "api_unavailable"


def test_auto_credit_is_disabled_by_default(monkeypatch):
    monkeypatch.delenv("BINANCE_PAY_AUTO_CREDIT", raising=False)
    assert ui.credit_if_active(SimpleNamespace(), None) is None


def test_native_copy_button_payload():
    kb = ui.deposit_keyboard({"receiver_uid": RECEIVER, "note": NOTE, "id": 1})
    assert kb.inline_keyboard[0][0].to_dict()["copy_text"] == {"text": RECEIVER}


def test_two_claimants_can_submit_but_only_one_verified_credit_commits(pg):
    first = store.open_intent(1, RECEIVER)
    second = store.open_intent(2, RECEIVER)
    assert first["note"] != second["note"]
    assert store.open_intent(1, RECEIVER)["id"] == first["id"]
    assert store.submit(first["id"], 2, ORDER)[0] == "expired"
    assert store.submit(first["id"], 1, ORDER)[0] == "submitted"
    assert store.submit(first["id"], 1, ORDER)[0] == "existing"
    assert store.submit(second["id"], 2, ORDER)[0] == "submitted"
    positive = validate(history())
    ready = []
    for claim in (first, second):
        checking = store.begin_check(claim["id"])
        assert store.begin_check(claim["id"]) is None
        ready.append(store.finish_check(checking, positive))
    with ThreadPoolExecutor(2) as pool:
        outcomes = list(pool.map(lambda x: store.commit_credit(x[1], 400 + x[0], {"credit": x[0]}), enumerate(ready)))
    assert sorted(outcomes) == [False, True]
    assert store.submit(store.open_intent(3, RECEIVER)["id"], 3, ORDER)[0] == "used"
    with database.get_conn() as conn:
        assert conn.execute("SELECT count(*) FROM binance_pay_credits").fetchone()[0] == 1


def test_rollback_and_canonical_id_alias_protection(pg, monkeypatch):
    successful = validate(history())
    def prepare(user, order):
        intent = store.open_intent(user, RECEIVER)
        assert store.submit(intent["id"], user, order)[0] == "submitted"
        return store.finish_check(store.begin_check(intent["id"]), successful)
    first = prepare(1, ORDER)
    other = prepare(2, OTHER_ORDER)
    with monkeypatch.context() as inner:
        inner.setattr(database, "_write_state", Mock(side_effect=RuntimeError("snapshot unavailable")))
        with pytest.raises(RuntimeError, match="snapshot unavailable"):
            store.commit_credit(first, 1, {})
    assert store.history(intent_id=first["id"])[0]["status"] == "ownership_verified"
    assert store.commit_credit(first, 1, {"wallet": "test"})
    assert not store.commit_credit(other, 2, {"wallet": "duplicate"})
    assert store.history(intent_id=other["id"])[0]["already_credited"]


def test_top_up_button_visible_with_verified_uid_but_deposit_intake_off(monkeypatch):
    import bot
    monkeypatch.setattr(bot, "USE_DATABASE", True)
    monkeypatch.setenv("BINANCE_PAY_RECEIVER_UID", RECEIVER)
    monkeypatch.delenv("BINANCE_PAY_API_KEY", raising=False)
    monkeypatch.delenv("BINANCE_PAY_API_SECRET", raising=False)
    keyboard = bot.deposit_menu_keyboard(user_id=123)
    assert [button.callback_data for row in keyboard.inline_keyboard for button in row] == [
        "bpay:open", "dep_method_crypto", "bpay:history", "user_back_to_dashboard",
    ]
    assert not ui.customer_enabled(bot, 123)


def test_unavailable_deposit_does_not_show_income_route(monkeypatch):
    import asyncio
    from unittest.mock import AsyncMock

    monkeypatch.setenv("BINANCE_PAY_RECEIVER_UID", RECEIVER)
    monkeypatch.delenv("BINANCE_PAY_API_KEY", raising=False)
    message = SimpleNamespace(chat_id=123, reply_text=AsyncMock())
    callback = SimpleNamespace(message=message, from_user=SimpleNamespace(id=123))
    asyncio.run(ui.callback(SimpleNamespace(USE_DATABASE=True),
                            SimpleNamespace(callback_query=callback), SimpleNamespace(), "bpay:open"))
    message.reply_text.assert_awaited_once()
    args, kwargs = message.reply_text.await_args
    assert args == (ui.UNAVAILABLE,)
    assert RECEIVER not in str(kwargs["reply_markup"].to_dict())


def test_admin_approval_uses_official_note_and_queues_success_once(pg, monkeypatch):
    from threading import RLock
    monkeypatch.setenv("BINANCE_PAY_RECEIVER_UID", RECEIVER)
    monkeypatch.setenv("BINANCE_PAY_AUTO_CREDIT", "0")
    wallet = {123: 4.00}
    shop = SimpleNamespace(
        ADMIN_IDS={42}, user_profiles={123: {"first_name": "Test", "username": "sample"}},
        is_admin=lambda user_id: user_id == 42, topup_credit_lock=RLock(),
        wallet_balance_usd=lambda user_id: Decimal(str(wallet[user_id])),
        user_wallet=wallet, _json_safe=lambda state: state, build_state_snapshot=lambda: {"wallet": wallet},
        add_transaction_record=Mock(return_value={"id": 61234}), discard_wallet_records=Mock(),
    )
    initial = store.open_intent(123, RECEIVER)
    assert store.submit(initial["id"], 123, ORDER)[0] == "submitted"
    store.remember_prompt(123, 55, initial["id"])
    assert store.prompt_intent(123, 55) == initial["id"]
    assert store.prompt_intent(42, 55) is None
    check = store.begin_check(initial["id"])
    observed = pay.Verification("ownership_pending", TX, Decimal("1.25"), "123456788",
                                int(check["created_at"].timestamp() * 1000) + 1)
    row = store.finish_check(check, observed, [(42, {"text": "Pending"})])
    assert ui.credit_if_active(shop, row) is None
    assert ui.credit_if_active(shop, row, reviewer=7, observed_note=row["note"]) is None
    assert ui.credit_if_active(shop, row, reviewer=42, observed_note="SL-" + "0" * 32) is None
    assert ui.credit_if_active(shop, row, reviewer=42, observed_note=row["note"]) == (Decimal("4.0"), Decimal("5.25"))
    assert wallet[123] == 5.25
    assert ui.credit_if_active(shop, row, reviewer=42, observed_note=row["note"]) is None
    assert wallet[123] == 5.25
    credits = store.history(intent_id=row["id"])
    assert credits[0]["reviewed_by"] == 42
    notifications = [store.take_notification(), store.take_notification()]
    assert {n["recipient"] for n in notifications} == {42, 123}
    customer = next(n for n in notifications if n["recipient"] == 123)
    assert "Previous Balance: 4.00" in customer["payload"]["text"]
    assert "New Balance: 5.25" in customer["payload"]["text"]
    assert "BINANCE PAY DEPOSIT CONFIRMED" in customer["payload"]["text"]
    assert "Amount Credited: 1.25 USDT" in customer["payload"]["text"]
    assert f"Order ID: {ORDER}" in customer["payload"]["text"]
    admin = next(n for n in notifications if n["recipient"] == 42)
    assert "Payer UID: 123456788" in admin["payload"]["text"]
    with store.cursor() as cur:
        cur.execute("SELECT credited_at FROM binance_pay_credits WHERE order_id = %s", (ORDER,))
        credited_at = cur.fetchone()["credited_at"]
    assert f"Credited at: {credited_at.isoformat(timespec='seconds')}" in admin["payload"]["text"]
    assert len(admin["payload"]["buttons"]) == 2
    assert store.take_notification() is None


def test_deposit_message_has_verified_name_two_buttons_and_no_minimum():
    intent = {"receiver_uid": RECEIVER, "note": NOTE}
    rendered = ui.render_deposit(intent, "SupremeLeaderShop", True)
    assert "SupremeLeaderShop" in rendered and RECEIVER in rendered
    assert "minimum" not in rendered.lower() and "maximum" not in rendered.lower()
    assert "18-digit" in rendered and NOTE in rendered
    assert len(ui.deposit_keyboard(intent).inline_keyboard[0]) == 2


def test_new_payment_instructions_require_confirmed_production_connectivity(monkeypatch):
    monkeypatch.setattr(pay, "can_lookup", lambda: True)
    monkeypatch.delenv("BINANCE_PAY_NEW_PAYMENTS", raising=False)
    assert not ui.payment_instructions_enabled()
    monkeypatch.setenv("BINANCE_PAY_NEW_PAYMENTS", "1")
    assert ui.payment_instructions_enabled()
    monkeypatch.setattr(pay, "can_lookup", lambda: False)
    assert not ui.payment_instructions_enabled()


@pytest.mark.parametrize("change,status", [
    ({}, "ownership_verified"),
    ({"status": None}, "payment_inconclusive"),
    ({"status": "PENDING"}, "payment_inconclusive"),
    ({"amount": "1.24"}, "amount_mismatch"),
    ({"amount": "-1.25"}, "payment_inconclusive"),
    ({"currency": "USDC"}, "payment_inconclusive"),
    ({"receiverInfo": {"binanceId": "234567890"}}, "payment_inconclusive"),
    ({"note": NOTE + " "}, "not_found"),
    ({"note": ""}, "not_found"),
    ({"transactionTime": 3001}, "late_payment"),
    ({"transactionTime": 999}, "ownership_conflict"),
])
def test_verify_by_exact_note_requires_intent_evidence(change, status):
    payload = history()
    payload["data"][0].update(change)
    result = pay.validate_history(payload, None, RECEIVER, NOTE, 1000, 3000, 4000, Decimal("1.25"))
    assert result.status == status
    assert result.ownership_verified == (status == "ownership_verified")
    if status == "ownership_verified":
        assert result.order_id == ORDER and result.transaction_id == TX and result.payment_final


def test_note_lookup_with_missing_status_duplicate_or_capped_history():
    payload = history()
    del payload["data"][0]["status"]
    selected = lambda: pay.validate_history(payload, None, RECEIVER, NOTE, 1000, 3000, 4000, Decimal("1.25"))
    assert selected().ownership_verified and not selected().payment_final
    payload["data"].append(dict(payload["data"][0], orderId=OTHER_ORDER))
    assert selected().status == "ambiguous"
    payload["data"] = [payload["data"][0]] + [{"orderId": OTHER_ORDER}] * 99
    assert selected().status == "history_incomplete"


def test_amount_intent_note_binding_expiry_and_cancel(pg):
    from datetime import timedelta

    amount = Decimal("1.25")
    intent = store.open_intent(123, RECEIVER, amount)
    assert intent["expires_at"] - intent["created_at"] == timedelta(minutes=15)
    assert len(intent["note"]) == 8
    assert set(intent["note"]) <= set(store.NOTE_ALPHABET)
    assert store.open_intent(123, RECEIVER, amount)["id"] == intent["id"]
    other = store.open_intent(124, RECEIVER, amount)
    assert other["note"] != intent["note"]
    assert store.begin_check(intent["id"], user_id=124) is None

    check = store.begin_check(intent["id"], user_id=123)
    assert store.begin_check(intent["id"], user_id=123) is None
    found = pay.Verification("ownership_verified", TX, amount, "123456788",
                             int(intent["created_at"].timestamp() * 1000) + 7000, True, True, ORDER)
    store.close_intent(123, intent["id"])
    row = store.finish_check(check, found)
    assert row["order_id"] == ORDER
    assert row["expires_at"] < intent["expires_at"]
    assert not store.commit_credit(row, 1, {})
    assert store.history(user_id=123)[0]["order_id"] == ORDER


def test_valid_note_claim_reuses_atomic_duplicate_protection(pg):
    amount = Decimal("1.25")
    initial = store.open_intent(123, RECEIVER, amount)
    claim_id = initial["id"]
    now_ms = int(initial["created_at"].timestamp() * 1000) + 1
    note_check = store.begin_check(claim_id, user_id=123)
    row = store.finish_check(note_check, pay.Verification(
        "ownership_verified", TX, amount, "123456788", now_ms, True, True, ORDER,
    ))
    assert row["order_id"] == ORDER
    assert store.commit_credit(row, 1, {"test_balance": "1.25"})
    other = store.open_intent(124, RECEIVER, amount)
    assert store.submit(other["id"], 124, ORDER)[0] == "used"
    assert store.begin_check(claim_id, user_id=123) is None


def test_new_auto_credit_needs_proven_note_completion_and_approved_intake(monkeypatch):
    monkeypatch.setenv("BINANCE_PAY_AUTO_CREDIT", "1")
    monkeypatch.setenv("BINANCE_PAY_RECEIVER_UID", RECEIVER)
    monkeypatch.delenv("BINANCE_PAY_NOTE_VERIFIED", raising=False)
    monkeypatch.delenv("BINANCE_PAY_COMPLETION_VERIFIED", raising=False)
    intent = {"receiver_uid": RECEIVER, "status": "ownership_verified",
              "payment_final": True, "expected_amount": Decimal("1.25")}
    assert ui.credit_if_active(SimpleNamespace(), intent) is None


def test_amount_payment_screen_uses_native_copy_and_verify_without_a_qr(monkeypatch):
    import asyncio
    from unittest.mock import AsyncMock

    monkeypatch.setenv("BINANCE_PAY_RECEIVER_UID", RECEIVER)
    monkeypatch.setenv("BINANCE_PAY_RECEIVER_NAME", "SupremeLeaderShop")
    monkeypatch.setenv("BINANCE_PAY_ACCEPT_DEPOSITS", "1")
    monkeypatch.setattr(ui, "payment_instructions_enabled", lambda: True)
    intent = {"receiver_uid": RECEIVER, "id": 42, "note": NOTE, "expected_amount": Decimal("5")}
    monkeypatch.setattr(store, "open_intent", Mock(return_value=intent))
    monkeypatch.setattr(store, "remember_prompt", Mock())
    who = SimpleNamespace(id=123)
    message = SimpleNamespace(chat_id=123, reply_text=AsyncMock(return_value=SimpleNamespace(message_id=1)))
    shop = SimpleNamespace(USE_DATABASE=True, ensure_channel_access=AsyncMock(return_value=True), user_state={})
    update = SimpleNamespace(callback_query=SimpleNamespace(from_user=who, message=message))
    asyncio.run(ui.callback(shop, update, SimpleNamespace(), "bpay:open"))
    assert "Choose an amount" in message.reply_text.await_args.args[0]
    asyncio.run(ui.callback(shop, update, SimpleNamespace(), "bpay:amount:5"))
    store.open_intent.assert_called_once_with(123, RECEIVER, Decimal("5"))
    text = message.reply_text.await_args.args[0]
    assert "5.00 USDT" in text and "15 minutes" in text and "SupremeLeaderShop" in text
    assert "automatically" in text and "Order ID" not in text
    assert shop.user_state[123] == {"step": "binance_menu"}
    keys = message.reply_text.await_args.kwargs["reply_markup"].inline_keyboard
    assert keys[0][0].to_dict()["copy_text"] == {"text": RECEIVER}
    assert keys[0][1].to_dict()["copy_text"] == {"text": NOTE}
    assert [key.callback_data for key in keys[1]] == ["bpay:verify:42", "bpay:cancel:42"]


def test_note_lookup_stops_before_signed_request_on_http_451(monkeypatch):
    monkeypatch.setenv("BINANCE_PAY_RECEIVER_UID", RECEIVER)
    monkeypatch.setenv("BINANCE_PAY_API_KEY", "mock-key")
    monkeypatch.setenv("BINANCE_PAY_API_SECRET", "mock-secret")
    call = Mock(return_value=Mock(status_code=451))
    monkeypatch.setattr(pay.requests, "get", call)
    result = pay.lookup(None, RECEIVER, NOTE, 1000, 3000, Decimal("1.25"))
    assert result.status == "api_unavailable"
    assert call.call_count == 1
    assert call.call_args.args[0].endswith("/api/v3/time")
    assert "headers" not in call.call_args.kwargs


def test_customer_lookup_throttle_applies_across_intents(pg):
    first = store.open_intent(123, RECEIVER, Decimal("5"))
    second = store.open_intent(123, RECEIVER, Decimal("10"))
    assert store.begin_check(first["id"], user_id=123)
    assert store.begin_check(second["id"], user_id=123) is None


def test_signed_render_retry_credits_only_the_intent_owner_once(pg, monkeypatch):
    from threading import RLock

    for name in ("AUTO_CREDIT", "NEW_PAYMENTS", "NOTE_VERIFIED", "COMPLETION_VERIFIED"):
        monkeypatch.setenv(f"BINANCE_PAY_{name}", "1")
    monkeypatch.setenv("BINANCE_PAY_VERIFIER_URL", "https://test.onrender.com/verify")
    monkeypatch.setenv("BINANCE_PAY_VERIFIER_SECRET", "a1" * 32)
    monkeypatch.setenv("BINANCE_PAY_RECEIVER_UID", RECEIVER)
    monkeypatch.setenv("BINANCE_PAY_API_KEY", "fake-read-only-key")
    monkeypatch.setenv("BINANCE_PAY_API_SECRET", "fake-binance-secret")
    intent = store.open_intent(123, RECEIVER, Decimal("1.25"))
    assert [row["id"] for row in store.retryable_checks()] == [intent["id"]]
    payload = history()
    created = int(intent["created_at"].timestamp() * 1000)
    payload["data"][0].update(note=intent["note"], transactionTime=created + 50)
    now_ms = created + 1000
    monkeypatch.setattr(pay, "time", lambda: now_ms / 1000)
    upstream = Mock(side_effect=lambda url, **kw: Mock(
        status_code=200, json=lambda: {"serverTime": now_ms} if url.endswith("/time") else payload,
    ))
    monkeypatch.setattr(pay.requests, "get", upstream)
    nonces = {}

    def exchange(url, *, data, headers, **kwargs):
        from contextlib import nullcontext
        from io import BytesIO
        from urllib3.response import HTTPResponse
        import json

        signed = headers["X-Pay-Signature"]
        key = verifier.verifier_key()
        now = int(verifier.time())
        request = json.loads(data)
        if request["note"] == intent["note"]:
            assert request["order"] is None
        assert verifier.verify_request(key, data + b" ", signed, nonces, now) is None
        body, proof = verifier.verify_request(key, data, signed, nonces, now)
        assert verifier.verify_request(key, data, signed, nonces, now) is None
        return nullcontext(SimpleNamespace(status_code=200, raw=HTTPResponse(body=BytesIO(body), preload_content=False),
                                           headers={"X-Pay-Signature": proof}))

    mock_post = Mock(side_effect=pay.requests.Timeout())
    monkeypatch.setattr(verifier.requests, "post", mock_post)
    wallet = {123: 4.00, 456: 0.00}
    shop = SimpleNamespace(
        ADMIN_IDS={42}, user_profiles={}, topup_credit_lock=RLock(),
        wallet_balance_usd=lambda uid: Decimal(str(wallet[uid])),
        user_wallet=wallet, _json_safe=lambda state: state, build_state_snapshot=lambda: {"wallet": wallet},
        add_transaction_record=Mock(return_value={"id": 61235}), discard_wallet_records=Mock(),
    )
    context = SimpleNamespace(job=SimpleNamespace(data=shop))
    asyncio.run(ui.retry_job(context))
    assert store.history(intent_id=intent["id"])[0]["status"] == "api_unavailable"
    assert wallet[123] == 4.00 and not store.retryable_checks()
    mock_post.side_effect = exchange
    bad = store.open_intent(456, RECEIVER, Decimal("1.25"))
    wrong_claim = store.submit(bad["id"], 456, ORDER)[1]
    assert asyncio.run(ui.check_claim(shop, wrong_claim, 456))["status"] == "ownership_conflict"
    with store.cursor() as cur:
        cur.execute("UPDATE binance_pay_intents SET checked_at=NOW()-INTERVAL '121 seconds', status='checking' WHERE id=%s",
                    (intent["id"],))
    asyncio.run(ui.retry_job(context))
    assert wallet == {123: 5.25, 456: 0.00}
    credited = store.history(intent_id=intent["id"])[0]
    assert credited["status"] == "credited" and credited["order_id"] == ORDER
    assert asyncio.run(ui.check_claim(shop, intent, 123)) is None
    shop.add_transaction_record.assert_called_once()
    with store.cursor() as cur:
        cur.execute("SELECT count(*) AS credits FROM binance_pay_credits")
        assert cur.fetchone()["credits"] == 1
        cur.execute("SELECT count(*) AS notices FROM binance_pay_notifications WHERE kind='credited'")
        assert cur.fetchone()["notices"] == 2


def test_notes_remain_reserved_after_expiry_and_credit(pg, monkeypatch):
    expected = Decimal("1.25")
    generated = iter(["AKCTGS13", "AKCTGS13", "QWERTY42", "QWERTY42", "ABCD1234"])
    monkeypatch.setattr(store, "generate_note", lambda: next(generated))
    expired = store.open_intent(121, RECEIVER, expected)
    store.close_intent(121, expired["id"])
    replacement = store.open_intent(121, RECEIVER, expected)
    assert expired["note"] == "AKCTGS13"
    assert replacement["note"] == "QWERTY42"
    checked = store.begin_check(replacement["id"], user_id=121)
    paid_at = int(replacement["created_at"].timestamp() * 1000) + 1
    paid = store.finish_check(checked, pay.Verification(
        "ownership_verified", TX, expected, "123456788", paid_at, True, True, ORDER,
    ))
    assert store.commit_credit(paid, 1, {"test_wallet": "1.25"})
    third = store.open_intent(122, RECEIVER, expected)
    assert third["note"] == "ABCD1234"
    with database.get_conn() as conn:
        reserved = conn.execute("SELECT note FROM binance_pay_intents ORDER BY id").fetchall()
    assert reserved == [("AKCTGS13",), ("QWERTY42",), ("ABCD1234",)]


def test_same_note_collision_is_retried_across_customers(pg, monkeypatch):
    from threading import Barrier, Lock, local

    gate = Barrier(2, timeout=8)
    state = local()
    lock = Lock()
    alternatives = iter(["ABCDEF12", "ZYXW9876"])

    def collide_once():
        if not getattr(state, "collided", False):
            state.collided = True
            gate.wait()
            return "AKCTGS13"
        with lock:
            return next(alternatives)

    monkeypatch.setattr(store, "generate_note", collide_once)
    with ThreadPoolExecutor(2) as pool:
        intents = list(pool.map(lambda user: store.open_intent(user, RECEIVER, Decimal("5.00")), (101, 102)))
    notes = {row["note"] for row in intents}
    assert len(notes) == 2 and "AKCTGS13" in notes


@pytest.mark.parametrize("note", ["AKCTGS13", "SL-" + "a" * 32])
def test_admin_review_accepts_short_and_legacy_notes_without_rewriting_them(monkeypatch, note):
    import asyncio
    from unittest.mock import AsyncMock

    reviewed = Mock(return_value=(Decimal("0"), Decimal("1.25")))
    monkeypatch.setattr(ui, "credit_if_active", reviewed)
    claim = {"already_credited": False}
    monkeypatch.setattr(store, "history", Mock(return_value=[claim]))
    shop = SimpleNamespace(USE_DATABASE=True, is_admin=lambda user: user == 42, user_state={42: {}})
    msg = SimpleNamespace(chat_id=42, reply_text=AsyncMock())
    update = SimpleNamespace(effective_user=SimpleNamespace(id=42), message=msg)
    asyncio.run(ui.text_step(shop, update, SimpleNamespace(),
                             {"step": "binance_admin_approve", "intent_id": 1}, note))
    reviewed.assert_called_once_with(shop, claim, reviewer=42, observed_note=note)

def test_one_pinned_pilot_credit_preserves_unconfirmed_finality(pg, monkeypatch):
    monkeypatch.setenv("BINANCE_PAY_VERIFIER_URL", verifier.FLY_VERIFIER_URL)
    monkeypatch.setenv("BINANCE_PAY_VERIFIER_SECRET", "ab" * 32)
    monkeypatch.setenv("BINANCE_PAY_PILOT_TELEGRAM_ID", "121")
    amount = Decimal("1")
    target = store.open_intent(121, RECEIVER, amount)
    other = store.open_intent(122, RECEIVER, amount)
    monkeypatch.setenv("BINANCE_PAY_PILOT_INTENT_ID", str(target["id"]))

    def verified(intent, order, tx):
        checked = store.begin_check(intent["id"])
        payment_time = int(intent["created_at"].timestamp() * 1000) + 1
        return store.finish_check(checked, pay.Verification(
            "ownership_verified", tx, amount, "123456788", payment_time, True, False, order,
        ))

    target = verified(target, ORDER, TX)
    other = verified(other, OTHER_ORDER, TX + "2")
    assert store.pilot_credit_eligible(target)
    assert not store.pilot_credit_eligible(other)
    assert not store.pilot_credit_eligible(dict(target, amount=Decimal("1.01")))
    assert not store.commit_credit(other, 3, {})
    assert not store.commit_credit(dict(target, note="OTHER123"), 3, {})
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda ledger: store.commit_credit(target, ledger, {}), (1, 2)))
    assert sorted(results) == [False, True]
    saved = store.customer_intent(121, target["id"])
    assert saved["status"] == "credited"
    assert not saved["payment_final"]

@pytest.mark.parametrize("offset,allow,matched,expected", [
    (2918, True, True, "ownership_verified"),
    (5000, True, True, "ownership_verified"),
    (5001, True, True, "late_payment"),
    (2918, False, True, "late_payment"),
    (2918, True, False, "late_payment"),
])
def test_pilot_5_grace_is_exact(offset, allow, matched, expected):
    order, tx, receiver, note = pay.PILOT_5_RECEIPT
    end = pay.PILOT_5_EXPIRY_MS
    data = history()
    row = data["data"][0]
    del row["status"]
    row.update(orderId=order, transactionId=tx if matched else TX, currency="USDT",
               amount="1.00", note=note, receiverInfo={"binanceId": receiver},
               transactionTime=end + offset)
    result = pay.validate_history(data, order, receiver, note, end - 900000, end, end + 10000,
                                  Decimal("1"), allow_pilot_grace=allow)
    assert result.status == expected
    assert result.payment_final is False


def test_pilot_5_grace_database_credit_is_atomic(pg, monkeypatch):
    from datetime import datetime, timezone

    order, tx, receiver, note = pay.PILOT_5_RECEIPT
    end = pay.PILOT_5_EXPIRY_MS
    monkeypatch.setenv("BINANCE_PAY_VERIFIER_URL", verifier.FLY_VERIFIER_URL)
    monkeypatch.setenv("BINANCE_PAY_VERIFIER_SECRET", "ab" * 32)
    monkeypatch.setenv("BINANCE_PAY_PILOT_TELEGRAM_ID", "7432130952")
    monkeypatch.setenv("BINANCE_PAY_PILOT_INTENT_ID", "5")
    with store.cursor() as cur:
        cur.execute("""
            INSERT INTO binance_pay_intents
            (id,user_id,receiver_uid,note,expected_amount,amount,order_id,transaction_id,
             transaction_time,created_at,expires_at,status,check_token)
            OVERRIDING SYSTEM VALUE VALUES (5,7432130952,%s,%s,1,1,%s,%s,%s,%s,%s,'ownership_verified','check')
            RETURNING *
        """, (receiver, note, order, tx, end + 5001,
              datetime.fromtimestamp((end - 900000) / 1000, timezone.utc),
              datetime.fromtimestamp(end / 1000, timezone.utc)))
        intent = cur.fetchone()
    assert not store.commit_credit(intent, 1, {})
    with store.cursor() as cur:
        cur.execute("UPDATE binance_pay_intents SET transaction_time=%s WHERE id=5", (end + 2918,))
    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(lambda ledger: store.commit_credit(intent, ledger, {}), (1, 2)))
    assert sorted(outcomes) == [False, True]
    with store.cursor() as cur:
        cur.execute("SELECT count(*) AS count FROM binance_pay_credits")
        assert cur.fetchone()["count"] == 1
    saved = store.customer_intent(7432130952, 5)
    assert not saved["payment_final"]
    assert saved["expires_at"] == intent["expires_at"]

def test_public_signed_history_credit_routes_and_credits_exactly_once(pg, monkeypatch):
    from threading import RLock
    from unittest.mock import AsyncMock

    for flag in ("ACCEPT_DEPOSITS", "NEW_PAYMENTS", "AUTO_CREDIT", "NOTE_VERIFIED", "HISTORY_AUTO_CREDIT"):
        monkeypatch.setenv("BINANCE_PAY_" + flag, "1")
    monkeypatch.setenv("BINANCE_PAY_VERIFIER_URL", verifier.FLY_VERIFIER_URL)
    monkeypatch.setenv("BINANCE_PAY_VERIFIER_SECRET", "ab" * 32)
    monkeypatch.setenv("BINANCE_PAY_RECEIVER_UID", RECEIVER)
    monkeypatch.setenv("BINANCE_PAY_RECEIVER_NAME", "SupremeLeaderShop")
    monkeypatch.delenv("BINANCE_PAY_COMPLETION_VERIFIED", raising=False)
    user = 123
    wallet = {user: 4.00}
    shop = SimpleNamespace(
        USE_DATABASE=True, ensure_channel_access=AsyncMock(return_value=True), user_state={},
        ADMIN_IDS={42}, user_profiles={}, topup_credit_lock=RLock(),
        wallet_balance_usd=lambda uid: Decimal(str(wallet[uid])), user_wallet=wallet,
        _json_safe=lambda state: state, build_state_snapshot=lambda: {"wallet": wallet},
        add_transaction_record=Mock(return_value={"id": 61235}), discard_wallet_records=Mock(),
    )
    message = SimpleNamespace(chat_id=user, reply_text=AsyncMock())
    update = SimpleNamespace(callback_query=SimpleNamespace(from_user=SimpleNamespace(id=user), message=message))
    asyncio.run(ui.callback(shop, update, None, "bpay:open"))
    assert "Choose an amount" in message.reply_text.call_args.args[0]
    asyncio.run(ui.callback(shop, update, None, "bpay:amount:5"))
    intent = store.retryable_checks()[0]
    body = message.reply_text.call_args.args[0]
    assert RECEIVER in body and intent["note"] in body and "5.00 USDT" in body

    def lookup(order, receiver, note, start, end, amount):
        assert order is None
        assert receiver == RECEIVER and note == intent["note"] and amount == 5
        return pay.Verification("ownership_verified", TX, amount, "123456788", start + 30, True, False, ORDER)

    monkeypatch.setattr(pay, "lookup", lookup)
    context = SimpleNamespace(job=SimpleNamespace(data=shop))
    asyncio.run(ui.retry_job(context))
    asyncio.run(ui.retry_job(context))
    assert wallet[user] == 9.0
    assert shop.add_transaction_record.call_count == 1
    saved = store.customer_intent(user, intent["id"])
    assert saved["status"] == "credited" and not saved["payment_final"]
    with store.cursor() as cur:
        cur.execute("SELECT count(*) AS n FROM binance_pay_credits")
        assert cur.fetchone()["n"] == 1
