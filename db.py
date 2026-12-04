"""
Shared database helpers used by the consumers.

The connection string comes from DATABASE_URL in .env:
local Docker Postgres during development, Neon after deployment.
"""
import os
import time

import psycopg
from dotenv import load_dotenv

load_dotenv(override=True)   # .env always wins over variables already set in the terminal

DATABASE_URL = os.getenv("DATABASE_URL")

CREATE_TABLES_SQL = """
CREATE TABLE IF NOT EXISTS wiki_edits (
    event_id      TEXT PRIMARY KEY,
    event_time    TIMESTAMPTZ NOT NULL,
    wiki          TEXT NOT NULL,
    language      TEXT,
    change_type   TEXT NOT NULL,
    namespace     INTEGER,
    title         TEXT,
    user_name     TEXT,
    is_bot        BOOLEAN NOT NULL,
    is_minor      BOOLEAN NOT NULL,
    old_length    INTEGER,
    new_length    INTEGER,
    bytes_changed INTEGER NOT NULL,
    produced_at   TIMESTAMPTZ,
    inserted_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_wiki_edits_event_time ON wiki_edits (event_time);
CREATE INDEX IF NOT EXISTS idx_wiki_edits_wiki ON wiki_edits (wiki);

CREATE TABLE IF NOT EXISTS wiki_anomalies (
    window_start   TIMESTAMPTZ NOT NULL,
    wiki           TEXT NOT NULL,
    edit_count     INTEGER NOT NULL,
    expected_edits DOUBLE PRECISION NOT NULL,
    std_dev        DOUBLE PRECISION NOT NULL,
    z_score        DOUBLE PRECISION NOT NULL,
    bot_share      DOUBLE PRECISION NOT NULL,
    detected_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, wiki)
);

CREATE TABLE IF NOT EXISTS wiki_minute_stats (
    window_start  TIMESTAMPTZ NOT NULL,
    wiki          TEXT NOT NULL,
    edit_count    INTEGER NOT NULL DEFAULT 0,
    bot_edits     INTEGER NOT NULL DEFAULT 0,
    new_pages     INTEGER NOT NULL DEFAULT 0,
    bytes_added   BIGINT NOT NULL DEFAULT 0,
    bytes_removed BIGINT NOT NULL DEFAULT 0,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, wiki)
);

CREATE TABLE IF NOT EXISTS wiki_alerts (
    event_id      TEXT PRIMARY KEY,
    event_time    TIMESTAMPTZ NOT NULL,
    detected_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    wiki          TEXT NOT NULL,
    title         TEXT,
    user_name     TEXT,
    bytes_changed INTEGER NOT NULL,
    alert_type    TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_wiki_alerts_event_time ON wiki_alerts (event_time);
"""


def get_connection():
    """Open a new connection to PostgreSQL."""
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL is not set. Add it to your .env file.")
    return psycopg.connect(DATABASE_URL)


def create_tables(conn):
    """Create the tables and indexes if they do not exist yet (safe to run every time)."""
    with conn.cursor() as cur:
        cur.execute(CREATE_TABLES_SQL)
    conn.commit()
def connect_with_retry(wait_seconds=5):
    """Keep trying until the database is reachable again (e.g. after a Wi-Fi drop)."""
    while True:
        try:
            return get_connection()
        except psycopg.OperationalError as exc:
            print(f"Cannot reach the database ({exc}). Retrying in {wait_seconds} s...")
            time.sleep(wait_seconds)