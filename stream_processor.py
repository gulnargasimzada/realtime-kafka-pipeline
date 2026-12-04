"""
Stream processor: reads events from the Kafka topic and computes two derived results
as the events arrive:

  1. wiki_minute_stats - per-wiki totals in 1-minute tumbling windows (by event time)
  2. wiki_alerts       - human edits that add or remove at least ALERT_BYTES bytes

Run:  python stream_processor.py            (consumer group: stream-processor)
Stop: Ctrl+C
"""
import argparse
import json
import os
import time
from collections import defaultdict
from datetime import datetime

import psycopg
from confluent_kafka import Consumer, KafkaException
from dotenv import load_dotenv

from db import connect_with_retry, create_tables

load_dotenv()

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "wiki-edits")
ALERT_BYTES = int(os.getenv("ALERT_BYTES", "10000"))
FLUSH_SECONDS = 5      # write aggregated results to the database every 5 seconds
BATCH_SIZE = 500

# Add this flush's counts on top of whatever the window already has
UPSERT_STATS_SQL = """
INSERT INTO wiki_minute_stats (
    window_start, wiki, edit_count, bot_edits, new_pages, bytes_added, bytes_removed, updated_at
) VALUES (
    %(window_start)s, %(wiki)s, %(edit_count)s, %(bot_edits)s, %(new_pages)s,
    %(bytes_added)s, %(bytes_removed)s, now()
)
ON CONFLICT (window_start, wiki) DO UPDATE SET
    edit_count    = wiki_minute_stats.edit_count    + EXCLUDED.edit_count,
    bot_edits     = wiki_minute_stats.bot_edits     + EXCLUDED.bot_edits,
    new_pages     = wiki_minute_stats.new_pages     + EXCLUDED.new_pages,
    bytes_added   = wiki_minute_stats.bytes_added   + EXCLUDED.bytes_added,
    bytes_removed = wiki_minute_stats.bytes_removed + EXCLUDED.bytes_removed,
    updated_at    = now()
"""

INSERT_ALERT_SQL = """
INSERT INTO wiki_alerts (event_id, event_time, wiki, title, user_name, bytes_changed, alert_type)
VALUES (%(event_id)s, %(event_time)s, %(wiki)s, %(title)s, %(user_name)s,
        %(bytes_changed)s, %(alert_type)s)
ON CONFLICT (event_id) DO NOTHING
"""


def window_start(event_time):
    """Tumbling window: cut the event time down to the start of its minute."""
    return datetime.fromisoformat(event_time).replace(second=0, microsecond=0)


def empty_window():
    return {"edit_count": 0, "bot_edits": 0, "new_pages": 0, "bytes_added": 0, "bytes_removed": 0}


def add_to_window(windows, event):
    """Update the in-memory totals of the event's (minute, wiki) window."""
    key = (window_start(event["event_time"]), event["wiki"])
    w = windows[key]
    w["edit_count"] += 1
    w["bot_edits"] += 1 if event["is_bot"] else 0
    w["new_pages"] += 1 if event["change_type"] == "new" else 0
    change = event["bytes_changed"]
    if change > 0:
        w["bytes_added"] += change
    else:
        w["bytes_removed"] += -change


def check_alert(event):
    """Alert rule: a human edit to an article that adds or removes at least ALERT_BYTES bytes."""
    if event["is_bot"]:
        return None
    if event["namespace"] != 0:      # articles only: skip user pages, sandboxes, talk pages
        return None
    change = event["bytes_changed"]
    if change >= ALERT_BYTES:
        alert_type = "large_addition"
    elif change <= -ALERT_BYTES:
        alert_type = "large_removal"
    else:
        return None
    return {
        "event_id": event["event_id"],
        "event_time": datetime.fromisoformat(event["event_time"]),
        "wiki": event["wiki"],
        "title": event["title"],
        "user_name": event["user_name"],
        "bytes_changed": change,
        "alert_type": alert_type,
    }


def flush(conn, windows, alerts):
    """Write the aggregated windows and new alerts in one transaction (retry on connection loss)."""
    stats_rows = [{"window_start": k[0], "wiki": k[1], **v} for k, v in windows.items()]
    while True:
        try:
            with conn.cursor() as cur:
                if stats_rows:
                    cur.executemany(UPSERT_STATS_SQL, stats_rows)
                if alerts:
                    cur.executemany(INSERT_ALERT_SQL, alerts)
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
    parser.add_argument("--group", default="stream-processor", help="Kafka consumer group id")
    args = parser.parse_args()

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": args.group,             # its own group: reads every event independently
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,        # commit only after results are in the database
    })
    consumer.subscribe([TOPIC])

    conn = connect_with_retry()
    create_tables(conn)

    windows = defaultdict(empty_window)     # (window_start, wiki) -> running totals
    alerts = []
    events_since_flush = 0
    total_events, total_alerts = 0, 0
    last_flush = time.time()

    print(f"Stream processor started: topic '{TOPIC}', group '{args.group}', "
          f"alert threshold {ALERT_BYTES} bytes")

    try:
        while True:
            messages = consumer.consume(num_messages=BATCH_SIZE, timeout=1.0)

            for msg in messages:
                if msg.error():
                    print(f"Kafka error: {msg.error()}")
                    continue
                try:
                    event = json.loads(msg.value())
                    add_to_window(windows, event)
                    alert = check_alert(event)
                except (json.JSONDecodeError, KeyError, TypeError, ValueError):
                    continue
                if alert:
                    alerts.append(alert)
                    print(f"ALERT {alert['alert_type']}: [{alert['wiki']}] "
                          f"{(alert['title'] or '')[:50]} ({alert['bytes_changed']:+} bytes)")
                events_since_flush += 1

            # Every FLUSH_SECONDS: write results, then commit Kafka offsets
            if time.time() - last_flush >= FLUSH_SECONDS:
                if events_since_flush:
                    conn = flush(conn, windows, alerts)
                    try:
                        consumer.commit(asynchronous=False)
                    except KafkaException as exc:
                        print(f"Offset commit skipped: {exc}")
                    total_events += events_since_flush
                    total_alerts += len(alerts)
                    print(f"Flushed {events_since_flush} events into {len(windows)} "
                          f"wiki-minute windows | alerts this run: {total_alerts}")
                windows.clear()
                alerts.clear()
                events_since_flush = 0
                last_flush = time.time()
    except KeyboardInterrupt:
        print("\nStopping stream processor...")
    finally:
        if events_since_flush:              # do not lose the last few seconds
            conn = flush(conn, windows, alerts)
            try:
                consumer.commit(asynchronous=False)
            except KafkaException:
                pass
        consumer.close()
        conn.close()
        print(f"Done. Processed {total_events + events_since_flush} events this run.")


if __name__ == "__main__":
    main()