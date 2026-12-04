"""
Producer: reads the live Wikipedia recent-changes stream (Wikimedia EventStreams, SSE)
and writes every Wikipedia edit to the Kafka topic as a JSON message.

Run:  python producer.py
Stop: Ctrl+C
"""
import json
import os
import time
from datetime import datetime, timezone

import requests
from confluent_kafka import Producer
from dotenv import load_dotenv

load_dotenv()

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "wiki-edits")
USER_AGENT = os.getenv("WIKI_USER_AGENT", "DukeMIDS-KafkaStudentProject/1.0")
STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"

KEEP_TYPES = {"edit", "new"}   # only changes that modify page text
LOG_EVERY = 100                # print a progress line every N events


def stream_changes(last_event_id=None):
    """Connect to the SSE stream and yield (sse_id, data) for every message.

    SSE is plain text: each message is a block of 'field: value' lines
    ended by an empty line. Lines starting with ':' are heartbeats.
    """
    headers = {"User-Agent": USER_AGENT, "Accept": "text/event-stream"}
    if last_event_id:
        # Ask the server to resume right after the last message we saw
        headers["Last-Event-ID"] = last_event_id

    with requests.get(STREAM_URL, headers=headers, stream=True, timeout=(10, 60)) as resp:
        resp.raise_for_status()
        resp.encoding = "utf-8"
        data_lines, sse_id = [], None
        for line in resp.iter_lines(decode_unicode=True):
            if line is None:
                continue
            if line == "":                      # end of one message
                if data_lines:
                    yield sse_id, "\n".join(data_lines)
                data_lines, sse_id = [], None
            elif line.startswith(":"):          # heartbeat / comment
                continue
            elif line.startswith("data:"):
                data_lines.append(line[5:].lstrip())
            elif line.startswith("id:"):
                sse_id = line[3:].strip()


def to_event(change):
    """Turn one raw Wikimedia change into our flat event, or None to skip it."""
    meta = change.get("meta", {})
    server = change.get("server_name", "")

    if meta.get("domain") == "canary":          # Wikimedia's internal test events
        return None
    if change.get("type") not in KEEP_TYPES:
        return None
    if not server.endswith("wikipedia.org"):    # Wikipedia only, no Wikidata/Commons
        return None
    if not meta.get("id"):
        return None

    length = change.get("length") or {}
    old_len = length.get("old") or 0            # brand-new pages have no old length
    new_len = length.get("new") or 0

    return {
        "event_id": meta["id"],
        "event_time": meta.get("dt"),
        "wiki": change.get("wiki"),
        "language": server.split(".")[0],
        "change_type": change.get("type"),
        "namespace": change.get("namespace"),
        "title": change.get("title"),
        "user_name": change.get("user"),
        "is_bot": bool(change.get("bot", False)),
        "is_minor": bool(change.get("minor", False)),
        "old_length": old_len,
        "new_length": new_len,
        "bytes_changed": new_len - old_len,
        "produced_at": datetime.now(timezone.utc).isoformat(),
    }


def send(producer, event, on_delivery):
    """Write one event to Kafka. If the local buffer is full, wait and retry."""
    while True:
        try:
            producer.produce(
                TOPIC,
                key=event["wiki"],              # same wiki -> same partition
                value=json.dumps(event),
                on_delivery=on_delivery,
            )
            return
        except BufferError:
            producer.poll(1)                    # let Kafka drain the buffer


def main():
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "client.id": "wiki-edits-producer",
        "acks": "all",          # wait until the broker has stored the message
        "linger.ms": 50,        # batch messages for up to 50 ms for efficiency
    })

    stats = {"confirmed": 0, "failed": 0}

    def on_delivery(err, msg):
        if err is not None:
            stats["failed"] += 1
            print(f"Delivery failed: {err}")
        else:
            stats["confirmed"] += 1

    sent = 0
    last_sse_id = None
    print(f"Producer started: {STREAM_URL} -> Kafka topic '{TOPIC}' at {BOOTSTRAP}")

    try:
        while True:
            try:
                for sse_id, data in stream_changes(last_sse_id):
                    if sse_id:
                        last_sse_id = sse_id
                    try:
                        change = json.loads(data)
                    except json.JSONDecodeError:
                        continue

                    event = to_event(change)
                    if event is None:
                        continue

                    send(producer, event, on_delivery)
                    producer.poll(0)            # trigger delivery callbacks
                    sent += 1

                    if sent % LOG_EVERY == 0:
                        print(
                            f"{sent} edits sent | confirmed={stats['confirmed']} "
                            f"failed={stats['failed']} | last: [{event['wiki']}] "
                            f"{(event['title'] or '')[:60]}"
                        )
                print("Stream closed by server. Reconnecting...")
            except requests.RequestException as exc:
                print(f"Stream connection problem: {exc}. Reconnecting in 5 s...")
                time.sleep(5)
    except KeyboardInterrupt:
        print("\nStopping producer...")
    finally:
        producer.flush(10)                      # send whatever is still buffered
        print(f"Done. Sent={sent}, confirmed={stats['confirmed']}, failed={stats['failed']}")


if __name__ == "__main__":
    main()