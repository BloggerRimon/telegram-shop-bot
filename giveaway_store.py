"""PostgreSQL state for numbered giveaways and their delivery queue."""

from secrets import SystemRandom, token_hex

from psycopg.rows import dict_row
from psycopg.types.json import Jsonb


ENTRY_LIMIT = 200
PRIZE_COUNT = 20


def init_schema(cur):
    cur.execute("""
        CREATE TABLE IF NOT EXISTS giveaway_campaigns (
            code TEXT PRIMARY KEY,
            owner_id BIGINT NOT NULL,
            prize_lines JSONB NOT NULL CHECK (jsonb_array_length(prize_lines) = 20),
            state TEXT NOT NULL DEFAULT 'draft'
                CHECK (state IN ('draft', 'publishing', 'open', 'drawn', 'announced')),
            channel_id BIGINT,
            post_id BIGINT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            drawn_at TIMESTAMPTZ,
            announced_at TIMESTAMPTZ,
            result_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            result_error TEXT
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS giveaway_entries (
            campaign_code TEXT NOT NULL REFERENCES giveaway_campaigns(code),
            user_id BIGINT NOT NULL,
            ticket INTEGER NOT NULL CHECK (ticket BETWEEN 1 AND 200),
            entered_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            prize_index INTEGER CHECK (prize_index BETWEEN 0 AND 19),
            delivered_at TIMESTAMPTZ,
            delivery_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            delivery_error TEXT,
            PRIMARY KEY (campaign_code, user_id),
            UNIQUE (campaign_code, ticket),
            UNIQUE (campaign_code, prize_index)
        )
    """)


def create(db, owner_id, prizes):
    code = token_hex(8)
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO giveaway_campaigns (code, owner_id, prize_lines) VALUES (%s, %s, %s)",
            (code, owner_id, Jsonb(prizes)),
        )
    return code


def campaigns(db, code=None):
    with db.get_conn() as conn, conn.cursor(row_factory=dict_row) as cur:
        cur.execute("""
            SELECT c.code, c.state, c.channel_id, c.post_id, c.result_error,
                   COUNT(e.ticket) AS entered, COUNT(e.delivered_at) AS delivered,
                   COUNT(e.delivery_error) FILTER (WHERE e.delivered_at IS NULL) AS delivery_errors
              FROM giveaway_campaigns c LEFT JOIN giveaway_entries e ON e.campaign_code = c.code
             WHERE (%s::text IS NULL OR c.code = %s)
             GROUP BY c.code ORDER BY c.created_at DESC LIMIT 8
        """, (code, code))
        return cur.fetchall()


def begin_publication(db, code, channel_id):
    with db.get_conn() as conn:
        return conn.execute("""
            UPDATE giveaway_campaigns SET state = 'publishing', channel_id = %s
             WHERE code = %s AND state = 'draft'
        """, (channel_id, code)).rowcount == 1


def end_publication(db, code, post_id=None):
    with db.get_conn() as conn:
        return conn.execute("""
            UPDATE giveaway_campaigns SET state = %s, post_id = %s
             WHERE code = %s AND state = 'publishing'
        """, ('open' if post_id else 'draft', post_id, code)).rowcount == 1


def status(db, code, user_id):
    with db.get_conn() as conn, conn.cursor(row_factory=dict_row) as cur:
        cur.execute("""
            SELECT c.state, c.channel_id, e.ticket, e.prize_index, e.delivered_at
              FROM giveaway_campaigns c LEFT JOIN giveaway_entries e
                ON e.campaign_code = c.code AND e.user_id = %s
             WHERE c.code = %s
        """, (user_id, code))
        return cur.fetchone()


def enter(db, code, user_id):
    """Assign tickets and freeze the draw in the same campaign transaction."""
    with db.get_conn() as conn, conn.cursor(row_factory=dict_row) as cur:
        cur.execute("SELECT state FROM giveaway_campaigns WHERE code = %s FOR UPDATE", (code,))
        campaign = cur.fetchone()
        if not campaign:
            return None
        cur.execute("""
            SELECT ticket FROM giveaway_entries WHERE campaign_code = %s AND user_id = %s
        """, (code, user_id))
        existing = cur.fetchone()
        if existing or campaign["state"] != "open":
            return existing
        cur.execute("""
            SELECT COALESCE(MAX(ticket), 0) + 1 AS ticket FROM giveaway_entries WHERE campaign_code = %s
        """, (code,))
        entry = cur.fetchone()
        ticket = entry["ticket"]
        cur.execute("""
            INSERT INTO giveaway_entries (campaign_code, user_id, ticket, entered_at)
            VALUES (%s, %s, %s, CLOCK_TIMESTAMP())
        """, (code, user_id, ticket))
        if ticket == ENTRY_LIMIT:
            winners = SystemRandom().sample(range(1, ENTRY_LIMIT + 1), PRIZE_COUNT)
            cur.executemany("""
                UPDATE giveaway_entries SET prize_index = %s WHERE campaign_code = %s AND ticket = %s
            """, [(index, code, number) for index, number in enumerate(winners)])
            cur.execute("""
                UPDATE giveaway_campaigns SET state = 'drawn', drawn_at = NOW() WHERE code = %s
            """, (code,))
        return entry


def winners(db, code):
    with db.get_conn() as conn, conn.cursor(row_factory=dict_row) as cur:
        cur.execute("""
            SELECT ticket, user_id, entered_at, delivered_at, delivery_error
              FROM giveaway_entries WHERE campaign_code = %s AND prize_index IS NOT NULL ORDER BY ticket
        """, (code,))
        return cur.fetchall()


def reserve_results(db):
    with db.get_conn() as conn, conn.cursor(row_factory=dict_row) as cur:
        cur.execute("""
            UPDATE giveaway_campaigns SET result_attempt_at = NOW() + INTERVAL '2 minutes'
             WHERE code IN (
                SELECT code FROM giveaway_campaigns
                 WHERE state = 'drawn' AND result_attempt_at <= NOW()
                 ORDER BY drawn_at LIMIT 5 FOR UPDATE SKIP LOCKED
             )
             RETURNING code, channel_id, post_id
        """)
        return cur.fetchall()


def record_result(db, code, error=None, retry_after=60):
    with db.get_conn() as conn:
        conn.execute("""
            UPDATE giveaway_campaigns
               SET state = %s, announced_at = CASE WHEN %s::text IS NULL THEN NOW() ELSE NULL END,
                   result_error = %s, result_attempt_at = NOW() + %s * INTERVAL '1 second'
             WHERE code = %s AND state = 'drawn'
        """, ('drawn' if error else 'announced', error, error, retry_after, code))


def reserve_deliveries(db):
    with db.get_conn() as conn, conn.cursor(row_factory=dict_row) as cur:
        cur.execute("""
            WITH ready AS (
                SELECT e.campaign_code, e.user_id, c.prize_lines ->> e.prize_index AS prize
                  FROM giveaway_entries e JOIN giveaway_campaigns c ON c.code = e.campaign_code
                 WHERE c.state = 'announced' AND e.prize_index IS NOT NULL AND e.delivered_at IS NULL
                   AND e.delivery_attempt_at <= NOW()
                 ORDER BY e.delivery_attempt_at, e.ticket LIMIT 20 FOR UPDATE OF e SKIP LOCKED
            )
            UPDATE giveaway_entries AS e SET delivery_attempt_at = NOW() + INTERVAL '2 minutes'
              FROM ready WHERE e.campaign_code = ready.campaign_code AND e.user_id = ready.user_id
             RETURNING e.campaign_code, e.user_id, e.ticket, ready.prize
        """)
        return cur.fetchall()


def personal_prize(db, code, user_id):
    with db.get_conn() as conn, conn.cursor(row_factory=dict_row) as cur:
        cur.execute("""
            SELECT e.campaign_code, e.user_id, e.ticket, c.prize_lines ->> e.prize_index AS prize
              FROM giveaway_entries e JOIN giveaway_campaigns c ON c.code = e.campaign_code
             WHERE c.state = 'announced' AND c.code = %s AND e.user_id = %s AND e.prize_index IS NOT NULL
        """, (code, user_id))
        return cur.fetchone()


def record_delivery(db, code, user_id, error=None, retry_after=60):
    with db.get_conn() as conn:
        conn.execute("""
            UPDATE giveaway_entries
               SET delivered_at = CASE WHEN %s::text IS NULL THEN NOW() ELSE NULL END,
                   delivery_error = %s, delivery_attempt_at = NOW() + %s * INTERVAL '1 second'
             WHERE campaign_code = %s AND user_id = %s AND delivered_at IS NULL
        """, (error, error, retry_after, code, user_id))
