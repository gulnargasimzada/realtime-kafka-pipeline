"""
Shared database helpers used by the consumers.

The connection string comes from DATABASE_URL in .env:
local Docker Postgres during development, Neon after deployment.
"""
import os

import psycopg
from dotenv import load_dotenv

load_dotenv()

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