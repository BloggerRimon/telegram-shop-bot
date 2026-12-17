import os
import json
import threading
import time
from datetime import datetime
from decimal import Decimal
from contextlib import contextmanager

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
_state_revision = 0
_BOT_PROCESS_LOCK = 0x53555052454D45


def _json_default(value):
    if isinstance(value, datetime):
        return {"__datetime__": value.isoformat()}
    if isinstance(value, set):
        return list(value)
    if isinstance(value, Decimal):
        return float(value)
    return str(value)


def _restore_datetime(value):
    if isinstance(value, dict) and "__datetime__" in value:
        try:
            return datetime.fromisoformat(value["__datetime__"])
        except Exception:
            return value.get("__datetime__")
    if isinstance(value, dict):
        return {k: _restore_datetime(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_restore_datetime(v) for v in value]
    return value


def _to_jsonb(value):
    return Jsonb(value, dumps=lambda x: json.dumps(x, ensure_ascii=False, default=_json_default))


@contextmanager
def get_conn():
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL is not set")
    conn = psycopg.connect(DATABASE_URL)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


@contextmanager
def bot_process_slot(wait_seconds=60):
    """Hold one PostgreSQL session lock across startup, polling and shutdown."""
    with psycopg.connect(DATABASE_URL, autocommit=True, connect_timeout=5) as owner:
        deadline = time.monotonic() + wait_seconds
        while not owner.execute("SELECT pg_try_advisory_lock(%s)", (_BOT_PROCESS_LOCK,)).fetchone()[0]:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeError("Another bot process still owns the PostgreSQL worker lock")
            time.sleep(min(1, remaining))

        stopped = threading.Event()

        def check_session():
            while not stopped.wait(5):
                try:
                    owner.execute("SELECT 1")
                except psycopg.Error:
                    # A lost session can no longer exclude a replacement worker.
                    print("Bot lost its PostgreSQL worker lock; exiting for a fresh state load", flush=True)
                    os._exit(1)

        monitor = threading.Thread(target=check_session, name="bot-worker-lock", daemon=True)
        monitor.start()
        try:
            yield
        finally:
            stopped.set()
            monitor.join()


def init_db():
    """Create all required tables if they do not exist."""
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS bot_state (
                    key TEXT PRIMARY KEY,
                    value JSONB NOT NULL,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS users (
                    user_id BIGINT PRIMARY KEY,
                    username TEXT,
                    first_name TEXT,
                    last_name TEXT,
                    is_bot BOOLEAN NOT NULL DEFAULT FALSE,
                    wallet_balance NUMERIC(14, 2) NOT NULL DEFAULT 0,
                    first_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                """
            )
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS username TEXT;")
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS first_name TEXT;")
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS last_name TEXT;")
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS is_bot BOOLEAN NOT NULL DEFAULT FALSE;")
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS first_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW();")
            cur.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW();")

            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS transactions (
                    id BIGINT PRIMARY KEY,
                    user_id BIGINT NOT NULL,
                    tx_type TEXT NOT NULL,
                    amount NUMERIC(14, 2) NOT NULL DEFAULT 0,
                    status TEXT NOT NULL,
                    meta JSONB NOT NULL DEFAULT '{}'::jsonb,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS orders (
                    id BIGINT PRIMARY KEY,
                    user_id BIGINT NOT NULL,
                    product_id TEXT,
                    product TEXT,
                    qty INTEGER NOT NULL DEFAULT 1,
                    total NUMERIC(14, 2) NOT NULL DEFAULT 0,
                    status TEXT NOT NULL,
                    payment_type TEXT,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                """
            )
            cur.execute("CREATE INDEX IF NOT EXISTS idx_transactions_user_id ON transactions(user_id);")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_orders_user_id ON orders(user_id);")
            cur.execute("ALTER TABLE bot_state ADD COLUMN IF NOT EXISTS revision BIGINT NOT NULL DEFAULT 0")
            cur.execute("""
                CREATE TABLE IF NOT EXISTS cryptomus_order_deliveries (
                    payment_uuid UUID PRIMARY KEY,
                    invoice_order_id TEXT NOT NULL UNIQUE,
                    order_id BIGINT NOT NULL UNIQUE,
                    allocation JSONB NOT NULL,
                    delivery_state TEXT NOT NULL DEFAULT 'ready'
                        CHECK (delivery_state IN ('ready', 'sending', 'sent', 'review')),
                    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS cryptomus_admin_alerts (
                    payment_uuid UUID NOT NULL,
                    incident TEXT NOT NULL,
                    admin_id BIGINT NOT NULL,
                    reason TEXT NOT NULL,
                    state TEXT NOT NULL DEFAULT 'ready'
                        CHECK (state IN ('ready', 'sending', 'sent', 'failed', 'review')),
                    attempts INTEGER NOT NULL DEFAULT 0,
                    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    PRIMARY KEY (payment_uuid, incident, admin_id)
                )
            """)
            cur.execute("CREATE TABLE IF NOT EXISTS wallet_operations (request_key TEXT PRIMARY KEY)")
            from binance_pay_store import init_schema as init_binance_pay_schema

            init_binance_pay_schema(cur)
            # Additive: once-only claims for supplier order transitions.
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS seller_order_events (
                    provider_id TEXT NOT NULL,
                    external_order_id TEXT NOT NULL,
                    event TEXT NOT NULL,
                    owner TEXT NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    PRIMARY KEY (provider_id, external_order_id, event)
                );
                """
            )


def _write_state(cur, state):
    cur.execute("""
        INSERT INTO bot_state (key, value, revision, updated_at)
        SELECT 'main', %s, 1, NOW()
        WHERE %s = 0 OR EXISTS (SELECT 1 FROM bot_state WHERE key = 'main')
        ON CONFLICT (key) DO UPDATE
        SET value = EXCLUDED.value, revision = bot_state.revision + 1, updated_at = NOW()
        WHERE bot_state.revision = %s
        RETURNING revision
    """, (_to_jsonb(state), _state_revision, _state_revision))
    row = cur.fetchone()
    if row is None:
        raise RuntimeError("Bot state changed in another process; restart to reload it")
    return row[0]


def save_state(state: dict):
    """Save the full state, rejecting snapshots from a stale worker."""
    global _state_revision
    init_db()
    with get_conn() as conn:
        with conn.cursor() as cur:
            revision = _write_state(cur, state)
    _state_revision = revision


def save_wallet_operation(request_key, state):
    """Commit the request claim and authoritative wallet snapshot together."""
    global _state_revision
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("""
            INSERT INTO wallet_operations (request_key) VALUES (%s)
            ON CONFLICT DO NOTHING RETURNING 1
        """, (request_key,))
        if cur.fetchone() is None:
            return False
        revision = _write_state(cur, state)
    _state_revision = revision
    return True


def settle_cryptomus_order(payment_uuid, invoice_order_id, order_id, allocation, state):
    """Commit the payment claim, order, stock deduction and delivery job together."""
    global _state_revision
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("""
            INSERT INTO cryptomus_order_deliveries
                (payment_uuid, invoice_order_id, order_id, allocation)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            RETURNING order_id
        """, (payment_uuid, invoice_order_id, order_id, _to_jsonb(allocation)))
        if cur.fetchone() is None:
            cur.execute("""
                SELECT 1 FROM cryptomus_order_deliveries
                WHERE payment_uuid = %s AND invoice_order_id = %s
            """, (payment_uuid, invoice_order_id))
            return "duplicate" if cur.fetchone() else "conflict"
        revision = _write_state(cur, state)
    _state_revision = revision
    return "created"


def cryptomus_payment_claimed_elsewhere(payment_uuid, invoice_order_id):
    with get_conn() as conn:
        return conn.execute("""
            SELECT 1 FROM cryptomus_order_deliveries
            WHERE payment_uuid = %s AND invoice_order_id <> %s
        """, (payment_uuid, invoice_order_id)).fetchone() is not None


def enqueue_cryptomus_admin_alert(payment_uuid, incident, admin_id, reason):
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("""
            INSERT INTO cryptomus_admin_alerts (payment_uuid, incident, admin_id, reason)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT DO NOTHING RETURNING 1
        """, (payment_uuid, incident, admin_id, reason))
        return cur.fetchone() is not None


def has_cryptomus_admin_alert(payment_uuid, incident):
    with get_conn() as conn:
        return conn.execute("""
            SELECT 1 FROM cryptomus_admin_alerts WHERE payment_uuid=%s AND incident=%s LIMIT 1
        """, (payment_uuid, incident)).fetchone() is not None


def claim_cryptomus_admin_alert():
    with get_conn() as conn, conn.cursor(row_factory=dict_row) as cur:
        cur.execute("""
            WITH due AS (
                SELECT payment_uuid, incident, admin_id FROM cryptomus_admin_alerts
                WHERE state = 'ready' AND next_attempt_at <= NOW()
                ORDER BY next_attempt_at, payment_uuid, incident, admin_id
                LIMIT 1 FOR UPDATE SKIP LOCKED
            )
            UPDATE cryptomus_admin_alerts a SET state = 'sending',
                attempts = attempts + 1, next_attempt_at = NOW() + INTERVAL '5 minutes'
            FROM due WHERE (a.payment_uuid, a.incident, a.admin_id) =
                (due.payment_uuid, due.incident, due.admin_id)
            RETURNING a.payment_uuid::text, a.incident, a.admin_id, a.reason, a.attempts
        """)
        return cur.fetchone()


def finish_cryptomus_admin_alert(alert, state, delay=0):
    with get_conn() as conn:
        conn.execute("""
            UPDATE cryptomus_admin_alerts
            SET state = %s, next_attempt_at = NOW() + %s * INTERVAL '1 second'
            WHERE (payment_uuid, incident, admin_id) = (%s, %s, %s)
              AND state = 'sending' AND attempts = %s
        """, (state, delay, alert["payment_uuid"], alert["incident"], alert["admin_id"], alert["attempts"]))


def flag_interrupted_cryptomus_admin_alerts():
    with get_conn() as conn:
        return conn.execute("""
            UPDATE cryptomus_admin_alerts SET state = 'review'
            WHERE state = 'sending' AND next_attempt_at <= NOW()
            RETURNING payment_uuid::text, incident
        """).fetchall()


def bot_cutover_held():
    with get_conn() as conn:
        acquired, = conn.execute("""
            SELECT pg_try_advisory_xact_lock_shared(hashtext('telegram-shop-bot:production-cutover'))
        """).fetchone()
        return not acquired


def ready_cryptomus_deliveries():
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT payment_uuid::text FROM cryptomus_order_deliveries
            WHERE delivery_state = 'ready' AND next_attempt_at <= NOW()
            ORDER BY next_attempt_at LIMIT 50
        """)
        return [row[0] for row in cur.fetchall()]


def claim_cryptomus_delivery(payment_uuid):
    with get_conn() as conn, conn.cursor(row_factory=dict_row) as cur:
        cur.execute("""
            UPDATE cryptomus_order_deliveries
            SET delivery_state = 'sending', next_attempt_at = NOW() + INTERVAL '30 minutes'
            WHERE payment_uuid = %s AND delivery_state = 'ready' AND next_attempt_at <= NOW()
            RETURNING order_id, allocation
        """, (payment_uuid,))
        return cur.fetchone()


def cryptomus_order_delivery_time(payment_uuid, order_id):
    """Return the stored send time of the exact order and payment."""
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT next_attempt_at FROM cryptomus_order_deliveries
            WHERE payment_uuid = %s AND order_id = %s AND delivery_state = 'sent'
        """, (payment_uuid, order_id))
        row = cur.fetchone()
        return row[0] if row else None


def flag_interrupted_cryptomus_deliveries():
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("""
            UPDATE cryptomus_order_deliveries SET delivery_state = 'review'
            WHERE delivery_state = 'sending' AND next_attempt_at <= NOW()
            RETURNING payment_uuid::text
        """)
        return [row[0] for row in cur.fetchall()]


def finish_cryptomus_delivery(payment_uuid, state, retry_seconds=0):
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("""
            UPDATE cryptomus_order_deliveries
            SET delivery_state = %s, next_attempt_at = NOW() + %s * INTERVAL '1 second',
                allocation = CASE WHEN %s = 'sent' THEN '{}'::jsonb ELSE allocation END
            WHERE payment_uuid = %s AND delivery_state = 'sending'
        """, (state, retry_seconds, state, payment_uuid))


def load_state():
    """Load full bot state. Returns None if database is empty."""
    global _state_revision
    init_db()
    with get_conn() as conn:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute("SELECT value, revision FROM bot_state WHERE key = 'main';")
            row = cur.fetchone()
            _state_revision = row["revision"] if row else 0
            if not row:
                return None
            return _restore_datetime(row["value"])


def upsert_user(user_id: int, wallet_balance=0):
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO users (user_id, wallet_balance, updated_at)
                VALUES (%s, %s, NOW())
                ON CONFLICT (user_id)
                DO UPDATE SET wallet_balance = EXCLUDED.wallet_balance, updated_at = NOW();
                """,
                (int(user_id), Decimal(str(wallet_balance))),
            )


def upsert_transaction(tx: dict):
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO transactions (id, user_id, tx_type, amount, status, meta, created_at, updated_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id)
                DO UPDATE SET
                    user_id = EXCLUDED.user_id,
                    tx_type = EXCLUDED.tx_type,
                    amount = EXCLUDED.amount,
                    status = EXCLUDED.status,
                    meta = EXCLUDED.meta,
                    updated_at = EXCLUDED.updated_at;
                """,
                (
                    int(tx["id"]),
                    int(tx["user_id"]),
                    str(tx.get("type", "")),
                    Decimal(str(tx.get("amount", 0))),
                    str(tx.get("status", "")),
                    _to_jsonb(tx.get("meta", {}) or {}),
                    tx.get("created_at") or datetime.now(),
                    tx.get("updated_at") or datetime.now(),
                ),
            )


def upsert_order(order: dict):
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO orders (id, user_id, product_id, product, qty, total, status, payment_type, created_at, updated_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id)
                DO UPDATE SET
                    user_id = EXCLUDED.user_id,
                    product_id = EXCLUDED.product_id,
                    product = EXCLUDED.product,
                    qty = EXCLUDED.qty,
                    total = EXCLUDED.total,
                    status = EXCLUDED.status,
                    payment_type = EXCLUDED.payment_type,
                    updated_at = EXCLUDED.updated_at;
                """,
                (
                    int(order["id"]),
                    int(order["user_id"]),
                    order.get("product_id"),
                    order.get("product"),
                    int(order.get("qty", 1)),
                    Decimal(str(order.get("total", 0))),
                    str(order.get("status", "")),
                    order.get("payment_type"),
                    order.get("created_at") or datetime.now(),
                    order.get("updated_at") or datetime.now(),
                ),
            )


def upsert_user_profile(profile: dict):
    """Store Telegram profile details for admin User Details page."""
    init_db()
    # bot.py passes profiles through _json_safe(), which converts datetime values
    # into {"__datetime__": "..."}. Restore them before writing TIMESTAMPTZ columns.
    # This fixes: cannot adapt type 'dict' using placeholder '%s'
    profile = _restore_datetime(profile or {})
    user_id = int(profile.get("user_id"))
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO users (user_id, username, first_name, last_name, is_bot, wallet_balance, first_seen_at, last_seen_at, updated_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, NOW())
                ON CONFLICT (user_id)
                DO UPDATE SET
                    username = COALESCE(EXCLUDED.username, users.username),
                    first_name = COALESCE(EXCLUDED.first_name, users.first_name),
                    last_name = COALESCE(EXCLUDED.last_name, users.last_name),
                    is_bot = EXCLUDED.is_bot,
                    wallet_balance = EXCLUDED.wallet_balance,
                    last_seen_at = EXCLUDED.last_seen_at,
                    updated_at = NOW();
                """,
                (
                    user_id,
                    profile.get("username"),
                    profile.get("first_name"),
                    profile.get("last_name"),
                    bool(profile.get("is_bot", False)),
                    Decimal(str(profile.get("wallet_balance", 0))),
                    profile.get("first_seen_at") or datetime.now(),
                    profile.get("last_seen_at") or datetime.now(),
                ),
            )


def list_user_profiles(limit: int = 1000, offset: int = 0):
    init_db()
    with get_conn() as conn:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                """
                SELECT user_id, username, first_name, last_name, is_bot, wallet_balance, first_seen_at, last_seen_at
                FROM users
                ORDER BY last_seen_at DESC, user_id ASC
                LIMIT %s OFFSET %s;
                """,
                (int(limit), int(offset)),
            )
            return list(cur.fetchall())


def claim_seller_order_event(provider_id: str, external_order_id: str, event: str, owner: str) -> bool:
    """Claim a once-only order transition. True only for the owning instance.

    The first instance to insert the row owns the transition. A retry by the
    same instance (for example after a failed state save) is allowed again;
    any other instance is refused, so a completion/refund cannot apply twice.
    """
    init_db()
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO seller_order_events (provider_id, external_order_id, event, owner)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (provider_id, external_order_id, event) DO NOTHING
                RETURNING owner;
                """,
                (str(provider_id), str(external_order_id), str(event), str(owner)),
            )
            row = cur.fetchone()
            if row:
                return True
            cur.execute(
                """
                SELECT owner FROM seller_order_events
                WHERE provider_id = %s AND external_order_id = %s AND event = %s;
                """,
                (str(provider_id), str(external_order_id), str(event)),
            )
            existing = cur.fetchone()
            return bool(existing) and existing[0] == str(owner)
