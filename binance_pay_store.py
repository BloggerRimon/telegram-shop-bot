"""PostgreSQL storage for Binance Pay intents, verification and wallet claims."""
import os
import re
import secrets
import string
from contextlib import contextmanager

from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

import binance_pay as pay
import database


NOTE_ALPHABET = string.ascii_uppercase + string.digits


def generate_note():
    return "".join(secrets.choice(NOTE_ALPHABET) for _ in range(8))


def init_schema(cur):
    cur.execute("""
        CREATE TABLE IF NOT EXISTS binance_pay_intents (
            id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            user_id BIGINT NOT NULL,
            receiver_uid TEXT NOT NULL,
            note TEXT NOT NULL UNIQUE,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            expires_at TIMESTAMPTZ NOT NULL DEFAULT (NOW() + INTERVAL '1 hour'),
            order_id TEXT,
            status TEXT NOT NULL DEFAULT 'awaiting_order',
            transaction_id TEXT,
            amount NUMERIC(20, 8),
            payer_uid TEXT,
            transaction_time BIGINT,
            checked_at TIMESTAMPTZ,
            check_token TEXT,
            payment_final BOOLEAN NOT NULL DEFAULT FALSE,
            UNIQUE (user_id, order_id)
        )
    """)
    cur.execute("""
        CREATE INDEX IF NOT EXISTS binance_pay_order_lookup ON binance_pay_intents (order_id)
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS binance_pay_credits (
            order_id TEXT PRIMARY KEY,
            transaction_id TEXT NOT NULL UNIQUE,
            intent_id BIGINT NOT NULL UNIQUE REFERENCES binance_pay_intents(id),
            ledger_id BIGINT NOT NULL UNIQUE,
            credited_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
    """)

    cur.execute("ALTER TABLE binance_pay_intents ADD COLUMN IF NOT EXISTS reviewed_by BIGINT")
    cur.execute("ALTER TABLE binance_pay_intents ADD COLUMN IF NOT EXISTS expected_amount NUMERIC(20, 8)")
    cur.execute("""
        CREATE TABLE IF NOT EXISTS binance_pay_prompts (
            user_id BIGINT NOT NULL,
            message_id BIGINT NOT NULL,
            intent_id BIGINT NOT NULL REFERENCES binance_pay_intents(id),
            PRIMARY KEY (user_id, message_id)
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS binance_pay_notifications (
            intent_id BIGINT NOT NULL REFERENCES binance_pay_intents(id),
            kind TEXT NOT NULL,
            recipient BIGINT NOT NULL,
            payload JSONB NOT NULL,
            state TEXT NOT NULL DEFAULT 'ready',
            PRIMARY KEY (intent_id, kind, recipient)
        )
    """)


@contextmanager
def cursor():
    with database.get_conn() as conn, conn.cursor(row_factory=dict_row) as cur:
        yield cur


def open_intent(user_id, uid, expected_amount=None):
    with cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(%s)", (-user_id,))
        cur.execute("""
            SELECT * FROM binance_pay_intents WHERE user_id = %s AND receiver_uid = %s
            AND expected_amount IS NOT DISTINCT FROM %s
            AND order_id IS NULL AND expires_at > NOW() ORDER BY id DESC LIMIT 1
        """, (user_id, uid, expected_amount))
        intent = cur.fetchone()
        if intent:
            return intent
        for _ in range(10):
            cur.execute("""
                INSERT INTO binance_pay_intents (user_id, receiver_uid, note, expected_amount, expires_at)
                VALUES (%s, %s, %s, %s, NOW() + %s::interval)
                ON CONFLICT (note) DO NOTHING RETURNING *
            """, (user_id, uid, generate_note(), expected_amount,
                  "15 minutes" if expected_amount is not None else "1 hour"))
            intent = cur.fetchone()
            if intent:
                return intent
        raise RuntimeError("Could not allocate a unique Binance Pay note")


def submit(intent_id, user_id, order_id):
    with cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(%s)", (-user_id,))
        cur.execute("SELECT 1 FROM binance_pay_credits WHERE order_id = %s", (order_id,))
        if cur.fetchone():
            return "used", None
        cur.execute("SELECT * FROM binance_pay_intents WHERE user_id = %s AND order_id = %s", (user_id, order_id))
        prior = cur.fetchone()
        if prior:
            return "existing", prior
        cur.execute("""
            UPDATE binance_pay_intents SET order_id = %s, status = 'pending'
            WHERE id = %s AND user_id = %s AND order_id IS NULL
            RETURNING *
        """, (order_id, intent_id, user_id))
        row = cur.fetchone()
        return ("submitted", row) if row else ("expired", None)


def begin_check(intent_id, user_id=None):
    token = secrets.token_hex(16)
    with cursor() as cur:
        if user_id is not None:
            cur.execute("SELECT pg_advisory_xact_lock(%s)", (-user_id,))
            cur.execute("""
                SELECT 1 FROM binance_pay_intents
                WHERE user_id = %s AND checked_at > NOW() - INTERVAL '60 seconds' LIMIT 1
            """, (user_id,))
            if cur.fetchone():
                return None
        cur.execute("""
            UPDATE binance_pay_intents SET checked_at = NOW(), check_token = %s, status = 'checking'
            WHERE id = %s AND (order_id IS NOT NULL OR expected_amount IS NOT NULL)
            AND (%s::bigint IS NULL OR user_id = %s) AND status NOT IN ('credited', 'used')
            AND (checked_at IS NULL OR checked_at <= NOW() - INTERVAL '120 seconds')
            RETURNING *
        """, (token, intent_id, user_id, user_id))
        return cur.fetchone()


def retryable_checks():
    with cursor() as cur:
        cur.execute("""
            SELECT * FROM binance_pay_intents
            WHERE status IN ('awaiting_order', 'pending', 'api_unavailable', 'not_found',
                             'checking', 'ownership_verified')
              AND expected_amount IS NOT NULL
              AND (checked_at IS NULL OR checked_at <= NOW() - INTERVAL '120 seconds')
              AND expires_at >= NOW() - INTERVAL '1 hour'
            ORDER BY COALESCE(checked_at, created_at), id LIMIT 5
        """)
        return cur.fetchall()


def finish_check(intent, result, pending_notifications=()):
    with cursor() as cur:
        status = result.status
        order_id = intent["order_id"] or result.order_id
        if result.order_id and intent["order_id"] not in (None, result.order_id):
            status = "ownership_conflict"
        if result.order_id:
            cur.execute("SELECT pg_advisory_xact_lock(%s)", (-intent["user_id"],))
            cur.execute(
                "SELECT 1 FROM binance_pay_intents WHERE user_id = %s AND order_id = %s AND id <> %s",
                (intent["user_id"], result.order_id, intent["id"]),
            )
            if cur.fetchone():
                order_id = intent["order_id"]
                status = "ambiguous"
        if result.transaction_id:
            cur.execute("""
                SELECT 1 FROM binance_pay_credits WHERE order_id = %s OR transaction_id = %s
            """, (order_id, result.transaction_id))
            if cur.fetchone():
                status = "used"
        # Keep verified evidence across transient outages. A later positive
        # result must still come from a fresh check before affecting the wallet.
        cur.execute("""
            UPDATE binance_pay_intents SET status = %s, payment_final = %s,
                order_id = COALESCE(order_id, %s), transaction_id = COALESCE(%s, transaction_id), amount = COALESCE(%s, amount),
                payer_uid = COALESCE(%s, payer_uid), transaction_time = COALESCE(%s, transaction_time)
            WHERE id = %s AND check_token = %s AND order_id IS NOT DISTINCT FROM %s
                AND status = 'checking' RETURNING *
        """, (status, result.payment_final, order_id, result.transaction_id, result.amount, result.payer_uid,
              result.transaction_time, intent["id"], intent["check_token"], intent["order_id"]))
        row = cur.fetchone()
        if row and status != "used":
            enqueue(cur, intent["id"], "pending", pending_notifications)
        return row


def customer_intent(user_id, intent_id):
    with cursor() as cur:
        cur.execute("SELECT * FROM binance_pay_intents WHERE user_id = %s AND id = %s",
                    (user_id, intent_id))
        return cur.fetchone()


def history(user_id=None, order_id=None, intent_id=None):
    with cursor() as cur:
        cur.execute("""
            SELECT i.*, EXISTS (SELECT 1 FROM binance_pay_credits c
              WHERE c.order_id = i.order_id OR c.transaction_id = i.transaction_id) AS already_credited
            FROM binance_pay_intents i WHERE (i.order_id IS NOT NULL OR (i.expected_amount IS NOT NULL
                AND i.checked_at IS NOT NULL))
              AND (%s::bigint IS NULL OR i.user_id = %s)
              AND (%s::text IS NULL OR i.order_id = %s)
              AND (%s::bigint IS NULL OR i.id = %s)
            ORDER BY i.id DESC LIMIT 10
        """, (user_id, user_id, order_id, order_id, intent_id, intent_id))
        return cur.fetchall()


def signed_history_credit_enabled():
    from binance_pay_verifier import FLY_VERIFIER_URL, remote_config

    config = remote_config()
    return bool(config and config[0] == FLY_VERIFIER_URL and pay.receiver_uid() and all(
        os.getenv("BINANCE_PAY_" + flag) == "1"
        for flag in ("ACCEPT_DEPOSITS", "NEW_PAYMENTS", "AUTO_CREDIT", "NOTE_VERIFIED", "HISTORY_AUTO_CREDIT")
    ))


def pilot_target():
    from binance_pay_verifier import FLY_VERIFIER_URL, remote_config

    user = os.getenv("BINANCE_PAY_PILOT_TELEGRAM_ID", "")
    intent = os.getenv("BINANCE_PAY_PILOT_INTENT_ID", "")
    if not re.fullmatch(r"[1-9][0-9]{0,17}", user) or not re.fullmatch(r"[1-9][0-9]{0,17}", intent):
        return None
    config = remote_config()
    if config and config[0] == FLY_VERIFIER_URL:
        return int(user), int(intent)
    return None


def pilot_credit_eligible(intent):
    return bool(
        intent and pilot_target() == (intent.get("user_id"), intent.get("id"))
        and intent.get("status") == "ownership_verified"
        and intent.get("amount") is not None
        and 0 < intent["amount"] <= 1
        and intent.get("expected_amount") == intent["amount"]
    )


def commit_credit(intent, ledger_id, snapshot, *, reviewer=None, observed_note=None, build_notifications=None):
    """Claim both IDs in the same transaction as the authoritative wallet state."""
    pilot_user = intent.get("user_id") if reviewer is None and pilot_credit_eligible(intent) else None
    history_credit = reviewer is None and signed_history_credit_enabled()
    grace = pay.PILOT_5_GRACE_MS if (
        pilot_user == 7432130952 and intent["id"] == 5
        and (intent["order_id"], intent["transaction_id"], intent["receiver_uid"], intent["note"]) == pay.PILOT_5_RECEIPT
        and intent["amount"] == 1
    ) else 0
    with database.get_conn() as conn, conn.cursor() as cur:
        cur.execute("""
            UPDATE binance_pay_intents SET status = 'credited', reviewed_by = %s
            WHERE id = %s AND check_token = %s
                AND status IN ('ownership_verified', 'ownership_pending')
                AND (
                    (%s::bigint IS NULL AND status = 'ownership_verified' AND (
                        payment_final
                        OR (%s AND expected_amount = amount AND amount > 0
                            AND note = %s AND note ~ '^[A-Z0-9]{8}$')
                        OR (user_id = %s::bigint AND note = %s
                            AND expected_amount = amount AND amount > 0 AND amount <= 1)
                    ))
                    OR (%s::bigint IS NOT NULL AND note = %s
                        AND checked_at >= NOW() - INTERVAL '15 minutes')
                )
                AND (expected_amount IS NULL AND %s::bigint IS NULL OR (
                    transaction_time >= CEIL(EXTRACT(EPOCH FROM created_at) * 1000)
                    AND transaction_time <= FLOOR(EXTRACT(EPOCH FROM expires_at) * 1000)
                        + CASE WHEN id = 5 AND user_id = %s AND expected_amount = 1 AND note = %s
                            AND FLOOR(EXTRACT(EPOCH FROM expires_at) * 1000) = %s
                            THEN %s ELSE 0 END
                ))
                AND (expected_amount IS NULL OR expected_amount = amount)
                AND receiver_uid = %s AND order_id = %s AND transaction_id = %s AND amount = %s
            RETURNING id
        """, (reviewer, intent["id"], intent["check_token"], reviewer, history_credit, intent.get("note"), pilot_user, intent.get("note"),
              reviewer, observed_note, reviewer,
              pilot_user, intent.get("note"), pay.PILOT_5_EXPIRY_MS, grace,
              intent["receiver_uid"], intent["order_id"], intent["transaction_id"], intent["amount"]))
        if cur.fetchone() is None:
            return False
        cur.execute("""
            INSERT INTO binance_pay_credits (order_id, transaction_id, intent_id, ledger_id)
            VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING RETURNING credited_at
        """, (intent["order_id"], intent["transaction_id"], intent["id"], ledger_id))
        credit = cur.fetchone()
        if credit is None:
            conn.rollback()
            return False
        revision = database._write_state(cur, snapshot)
        cur.execute("UPDATE binance_pay_notifications SET state = 'superseded' "
                    "WHERE intent_id = %s AND kind = 'pending' AND state = 'ready'", (intent["id"],))
        if build_notifications is not None:
            enqueue(cur, intent["id"], "credited", build_notifications(credit[0]))
    database._state_revision = revision
    return True


def enqueue(cur, intent_id, kind, notifications):
    for recipient, payload in notifications:
        cur.execute("""
            INSERT INTO binance_pay_notifications (intent_id, kind, recipient, payload)
            VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING
        """, (intent_id, kind, recipient, Jsonb(payload)))


def take_notification():
    # Telegram does not accept an idempotency key. An interrupted or ambiguous
    # send is kept for review instead of replaying a possible success message.
    with cursor() as cur:
        cur.execute("""
            WITH next_notice AS (
                SELECT intent_id, kind, recipient FROM binance_pay_notifications
                WHERE state = 'ready' ORDER BY intent_id, kind DESC, recipient
                LIMIT 1 FOR UPDATE SKIP LOCKED
            )
            UPDATE binance_pay_notifications n SET state = 'sending'
            FROM next_notice q WHERE (n.intent_id, n.kind, n.recipient) =
                (q.intent_id, q.kind, q.recipient) RETURNING n.*
        """)
        return cur.fetchone()


def mark_notification(notice, delivered):
    with cursor() as cur:
        cur.execute("""
            UPDATE binance_pay_notifications SET state = %s
            WHERE intent_id = %s AND kind = %s AND recipient = %s AND state = 'sending'
        """, ("sent" if delivered else "review", notice["intent_id"], notice["kind"], notice["recipient"]))


def remember_prompt(user_id, message_id, intent_id):
    with cursor() as cur:
        cur.execute("""
            INSERT INTO binance_pay_prompts (user_id, message_id, intent_id)
            VALUES (%s, %s, %s) ON CONFLICT DO NOTHING
        """, (user_id, message_id, intent_id))


def prompt_intent(user_id, message_id):
    with cursor() as cur:
        cur.execute("SELECT intent_id FROM binance_pay_prompts WHERE user_id = %s AND message_id = %s",
                    (user_id, message_id))
        row = cur.fetchone()
        return row["intent_id"] if row else None


def close_intent(user_id, intent_id):
    with cursor() as cur:
        cur.execute("""
            UPDATE binance_pay_intents SET expires_at = LEAST(expires_at, NOW())
            WHERE user_id = %s AND id = %s AND expected_amount IS NOT NULL AND status NOT IN ('credited', 'used')
        """, (user_id, intent_id))
