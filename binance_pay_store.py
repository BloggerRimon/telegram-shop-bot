"""PostgreSQL storage for Binance Pay intents, verification and wallet claims."""
import secrets
from contextlib import contextmanager

from psycopg.rows import dict_row

import database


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


@contextmanager
def cursor():
    with database.get_conn() as conn, conn.cursor(row_factory=dict_row) as cur:
        yield cur


def open_intent(user_id, uid):
    with cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(%s)", (-user_id,))
        cur.execute("""
            SELECT * FROM binance_pay_intents WHERE user_id = %s AND receiver_uid = %s
            AND order_id IS NULL AND expires_at > NOW() ORDER BY id DESC LIMIT 1
        """, (user_id, uid))
        intent = cur.fetchone()
        if intent:
            return intent
        cur.execute("""
            INSERT INTO binance_pay_intents (user_id, receiver_uid, note)
            VALUES (%s, %s, %s) RETURNING *
        """, (user_id, uid, "SL-" + secrets.token_hex(16)))
        return cur.fetchone()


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
            WHERE id = %s AND user_id = %s AND order_id IS NULL AND expires_at > NOW()
            RETURNING *
        """, (order_id, intent_id, user_id))
        row = cur.fetchone()
        return ("submitted", row) if row else ("expired", None)


def begin_check(intent_id):
    token = secrets.token_hex(16)
    with cursor() as cur:
        cur.execute("""
            UPDATE binance_pay_intents SET checked_at = NOW(), check_token = %s
            WHERE id = %s AND order_id IS NOT NULL AND status <> 'credited'
            AND (checked_at IS NULL OR checked_at <= NOW() - INTERVAL '60 seconds')
            RETURNING *
        """, (token, intent_id))
        return cur.fetchone()


def finish_check(intent, result):
    with cursor() as cur:
        status = result.status
        if result.transaction_id:
            cur.execute("""
                SELECT 1 FROM binance_pay_credits WHERE order_id = %s OR transaction_id = %s
            """, (intent["order_id"], result.transaction_id))
            if cur.fetchone():
                status = "used"
        # Keep verified evidence across transient outages. A later positive
        # result must still come from a fresh check before affecting the wallet.
        cur.execute("""
            UPDATE binance_pay_intents SET status = %s, payment_final = %s,
                transaction_id = COALESCE(%s, transaction_id), amount = COALESCE(%s, amount),
                payer_uid = COALESCE(%s, payer_uid), transaction_time = COALESCE(%s, transaction_time)
            WHERE id = %s AND check_token = %s AND status <> 'credited' RETURNING *
        """, (status, result.payment_final, result.transaction_id, result.amount, result.payer_uid, result.transaction_time,
              intent["id"], intent["check_token"]))
        return cur.fetchone()


def history(user_id=None, order_id=None, intent_id=None):
    with cursor() as cur:
        cur.execute("""
            SELECT i.*, EXISTS (SELECT 1 FROM binance_pay_credits c
              WHERE c.order_id = i.order_id OR c.transaction_id = i.transaction_id) AS already_credited
            FROM binance_pay_intents i WHERE i.order_id IS NOT NULL
              AND (%s::bigint IS NULL OR i.user_id = %s)
              AND (%s::text IS NULL OR i.order_id = %s)
              AND (%s::bigint IS NULL OR i.id = %s)
            ORDER BY i.id DESC LIMIT 10
        """, (user_id, user_id, order_id, order_id, intent_id, intent_id))
        return cur.fetchall()


def commit_credit(intent, ledger_id, snapshot):
    """Claim both IDs in the same transaction as the authoritative wallet state."""
    with database.get_conn() as conn, conn.cursor() as cur:
        cur.execute("""
            UPDATE binance_pay_intents SET status = 'credited'
            WHERE id = %s AND check_token = %s AND status = 'ownership_verified' AND payment_final
                AND receiver_uid = %s AND order_id = %s AND transaction_id = %s AND amount = %s
            RETURNING id
        """, (intent["id"], intent["check_token"], intent["receiver_uid"], intent["order_id"],
              intent["transaction_id"], intent["amount"]))
        if cur.fetchone() is None:
            return False
        cur.execute("""
            INSERT INTO binance_pay_credits (order_id, transaction_id, intent_id, ledger_id)
            VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING RETURNING intent_id
        """, (intent["order_id"], intent["transaction_id"], intent["id"], ledger_id))
        if cur.fetchone() is None:
            conn.rollback()
            return False
        revision = database._write_state(cur, snapshot)
    database._state_revision = revision
    return True
