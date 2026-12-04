"""
Anomaly detector (extension B: sequential modeling).

Learns the normal edits-per-minute of every Wikipedia from its recent past and flags
minutes with an unusual burst of activity. Results go to the wiki_anomalies table.

Model, per wiki: a rolling window of the last HISTORY_MINUTES per-minute edit counts.
When a minute closes:  z = (count - mean) / max(std, 1)
The minute is an anomaly when the wiki has at least MIN_HISTORY minutes of history,
the count is at least MIN_EDITS, and z >= Z_THRESHOLD.

Minutes use event time. A minute closes once the watermark (the oldest "newest event
time" across partitions) is GRACE_SECONDS past its end. Events for a minute that is
already closed are late and are skipped.

The model lives in memory, so on start the detector replays the last WARMUP_MINUTES of
the topic (seek by timestamp). It warms up in seconds instead of learning from zero,
and it does not need to commit offsets.

Run:  python anomaly_detector.py   (consumer group: anomaly-detector)
Stop: Ctrl+C
"""
import json
import os
import statistics
import time
from collections import defaultdict, deque
from datetime import datetime, timedelta

import psycopg
from confluent_kafka import Consumer
from dotenv import load_dotenv

from db import connect_with_retry, create_tables

load_dotenv(override=True)

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "wiki-edits")
Z_THRESHOLD = float(os.getenv("ANOMALY_Z", "3.0"))
MIN_EDITS = int(os.getenv("ANOMALY_MIN_EDITS", "20"))
HISTORY_MINUTES = 30     # how much past the model remembers per wiki
MIN_HISTORY = 10         # minutes of history needed before judging a wiki
GRACE_SECONDS = 15       # wait this long after a minute ends before closing it
WARMUP_MINUTES = 60      # replay this much of the topic on start
BATCH_SIZE = 500

INSERT_SQL = """
INSERT INTO wiki_anomalies (
    window_start, wiki, edit_count, expected_edits, std_dev, z_score, bot_share
) VALUES (
    %(window_start)s, %(wiki)s, %(edit_count)s, %(expected_edits)s,
    %(std_dev)s, %(z_score)s, %(bot_share)s
)
ON CONFLICT (window_start, wiki) DO NOTHING
"""


class AnomalyDetector:
    def __init__(self):
        # minute -> wiki -> [edits, bot_edits] for minutes that are still open
        self.open_minutes = defaultdict(lambda: defaultdict(lambda: [0, 0]))
        # wiki -> last HISTORY_MINUTES closed per-minute counts
        self.history = defaultdict(lambda: deque(maxlen=HISTORY_MINUTES))
        # partition -> newest event time seen in that partition
        self.partition_max = {}
        self.expected_partitions = 1
        self.last_closed = None
        self.late_events = 0

    def watermark(self):
        """Oldest 'newest event time' across partitions: data before it has fully arrived."""
        if len(self.partition_max) < self.expected_partitions:
            return None
        return min(self.partition_max.values())

    def add(self, event, partition):
        ts = datetime.fromisoformat(event["event_time"])
        minute = ts.replace(second=0, microsecond=0)
        if self.last_closed is not None and minute <= self.last_closed:
            self.late_events += 1
            return
        counts = self.open_minutes[minute][event["wiki"]]
        counts[0] += 1
        counts[1] += 1 if event["is_bot"] else 0
        if partition not in self.partition_max or ts > self.partition_max[partition]:
            self.partition_max[partition] = ts

    def close_ready_minutes(self):
        """Close every open minute that ended at least GRACE_SECONDS before the watermark."""
        anomalies = []
        wm = self.watermark()
        if wm is None:
            return anomalies
        while self.open_minutes:
            oldest = min(self.open_minutes)
            if oldest + timedelta(seconds=60 + GRACE_SECONDS) > wm:
                break
            anomalies.extend(self._close(oldest))
        return anomalies

    def _close(self, minute):
        counts = self.open_minutes.pop(minute)
        found = []
        # Every known wiki gets a value for this minute (0 if it had no edits)
        for wiki in set(self.history) | set(counts):
            edits, bot_edits = counts.get(wiki, (0, 0))
            hist = self.history[wiki]
            if len(hist) >= MIN_HISTORY and edits >= MIN_EDITS:
                mean = statistics.fmean(hist)
                std = statistics.pstdev(hist)
                z = (edits - mean) / max(std, 1.0)
                if z >= Z_THRESHOLD:
                    found.append({
                        "window_start": minute,
                        "wiki": wiki,
                        "edit_count": edits,
                        "expected_edits": round(mean, 2),
                        "std_dev": round(std, 2),
                        "z_score": round(z, 2),
                        "bot_share": round(bot_edits / edits, 3),
                    })
            hist.append(edits)
        self.last_closed = minute
        print(f"Closed minute {minute:%H:%M} UTC: {len(counts)} active wikis, "
              f"{len(found)} anomalies, {self.late_events} late events so far")
        return found


def save(conn, anomalies):
    """Insert anomalies in one transaction; reconnect and retry if the connection drops."""
    while True:
        try:
            with conn.cursor() as cur:
                cur.executemany(INSERT_SQL, anomalies)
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
    detector = AnomalyDetector()

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "anomaly-detector",
        "enable.auto.commit": False,      # state is rebuilt by replay, so no commits needed
        "auto.offset.reset": "latest",
    })

    def on_assign(c, partitions):
        """Seek every partition WARMUP_MINUTES back in time so the model can warm up."""
        detector.expected_partitions = len(partitions)
        start_ms = int((time.time() - WARMUP_MINUTES * 60) * 1000)
        for p in partitions:
            p.offset = start_ms           # a timestamp here; offsets_for_times turns it into an offset
        c.assign(c.offsets_for_times(partitions, timeout=10))
        print(f"Replaying the last {WARMUP_MINUTES} minutes of '{TOPIC}' to warm up the model...")

    consumer.subscribe([TOPIC], on_assign=on_assign)

    conn = connect_with_retry()
    create_tables(conn)

    total = 0
    print(f"Anomaly detector started: z >= {Z_THRESHOLD}, at least {MIN_EDITS} edits/min, "
          f"history {HISTORY_MINUTES} min")

    try:
        while True:
            for msg in consumer.consume(num_messages=BATCH_SIZE, timeout=1.0):
                if msg.error():
                    continue
                try:
                    detector.add(json.loads(msg.value()), msg.partition())
                except (json.JSONDecodeError, KeyError, TypeError, ValueError):
                    continue

            anomalies = detector.close_ready_minutes()
            if anomalies:
                conn = save(conn, anomalies)
                total += len(anomalies)
                for a in anomalies:
                    print(f"ANOMALY [{a['wiki']}] {a['window_start']:%H:%M} UTC: "
                          f"{a['edit_count']} edits vs expected {a['expected_edits']:.1f} "
                          f"± {a['std_dev']:.1f} (z = {a['z_score']:.1f}, bots {a['bot_share']:.0%})")
    except KeyboardInterrupt:
        print("\nStopping anomaly detector...")
    finally:
        consumer.close()
        conn.close()
        print(f"Done. Saved {total} anomalies this run.")


if __name__ == "__main__":
    main()