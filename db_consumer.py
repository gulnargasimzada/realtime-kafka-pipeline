"""
DB consumer: reads events from the Kafka topic and stores each one
in the wiki_edits table in PostgreSQL.

Run:  python db_consumer.py            (consumer group: db-writer)
      python db_consumer.py --group X  (use another group name)
Stop: Ctrl+C
"""
import argparse
import json
import os
import time
from datetime import datetime

import psycopg
from confluent_kafka import Consumer, KafkaException
from dotenv import load_dotenv

from db import connect_with_retry, create_tables

load_dotenv()

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "wiki-edits")
BATCH_SIZE = 500

INSERT_SQL = """
INSERT INTO wiki_edits (
    event_id, event_time, wiki, language, change_type, namespace, title,
    user_name, is_bot, is_minor, old_length, new_length, bytes_changed, produced_at
) VALUES (
    %(event_id)s, %(event_time)s, %(wiki)s, %(language)s, %(change_type)s,
    %(namespace)s, %(title)s, %(user_name)s, %(is_bot)s, %(is_minor)s,
    %(old_length)s, %(new_length)s, %(bytes_changed)s, %(produced_at)s
)
ON CONFLICT (event_id) DO NOTHING
"""


def parse_time(value):
    """Convert an ISO 8601 string (e.g. '2026-12-04T18:10:03Z') to a datetime."""
    return datetime.fromisoformat(value) if value else None


def to_row(event):
    """Turn one Kafka message (dict) into a row for the INSERT, or None if invalid."""
    if not event.get("event_id") or not event.get("event_time"):
        return None
    row = dict(event)
    row["event_time"] = parse_time(event["event_time"])
    row["produced_at"] = parse_time(event.get("produced_at"))
    return row


def insert_batch(conn, rows):
    """Insert a batch in one transaction. Reconnect and retry if the connection drops."""
    while True:
        try:
            with conn.cursor() as cur:
                cur.executemany(INSERT_SQL, rows)
            conn.commit()
            return conn
        except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
            print(f"Database connection problem: {exc}. Reconnecting in 5 s...")
            time.sleep(5)
            try:
                conn.close()
            except Exception:
                pass
            conn = connect_with_retry()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--group", default="db-writer", help="Kafka consumer group id")
    args = parser.parse_args()

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": args.group,             # this service's own consumer group
        "auto.offset.reset": "earliest",    # a new group starts from the oldest message
        "enable.auto.commit": False,        # we commit only after the DB write succeeds
    })
    consumer.subscribe([TOPIC])

    conn = connect_with_retry()
    create_tables(conn)

    total = 0
    print(f"DB consumer started: topic '{TOPIC}', group '{args.group}' -> table wiki_edits")

    try:
        while True:
            messages = consumer.consume(num_messages=BATCH_SIZE, timeout=1.0)
            if not messages:
                continue

            rows = []
            for msg in messages:
                if msg.error():
                    print(f"Kafka error: {msg.error()}")
                    continue
                try:
                    event = json.loads(msg.value())
                except (json.JSONDecodeError, TypeError):
                    continue
                row = to_row(event)
                if row:
                    rows.append(row)

            if rows:
                conn = insert_batch(conn, rows)
                total += len(rows)

            # Data is safely in the database, now tell Kafka we are done with these offsets
            try:
                consumer.commit(asynchronous=False)
            except KafkaException as exc:
                print(f"Offset commit skipped: {exc}")

            print(f"Stored batch of {len(rows)} | total stored this run: {total}")
    except KeyboardInterrupt:
        print("\nStopping DB consumer...")
    finally:
        consumer.close()   # leave the group cleanly
        conn.close()
        print(f"Done. Stored {total} events this run.")


if __name__ == "__main__":
    main()