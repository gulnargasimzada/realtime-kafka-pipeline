# Real-Time Wikipedia Edits Pipeline

**Live dashboard:** https://live-wikipedia-edits.streamlit.app/

Every few seconds, people and bots around the world change Wikipedia: they fix typos, write new articles, vandalize pages and revert the vandalism. This project streams **every edit on every Wikipedia language edition** in real time through Apache Kafka, stores it in PostgreSQL, computes live statistics, alerts and anomalies on the stream, and shows everything on a Streamlit dashboard that refreshes itself every 5 seconds.

![Dashboard](docs/dashboard_live.png)

---

## The story

Wikipedia feels static when you read it, but it changes 600–700 times per minute. I wanted to answer questions that only a live stream can answer:

- **How busy is Wikipedia right now, and which language editions are the most active?**
- **How much of the editing is done by bots instead of humans?**
- **Can we catch vandalism as it happens?** A human deleting most of an article in one edit is a classic sign of page blanking.
- **Can a model learn what "normal" looks like for each Wikipedia and flag unusual bursts of activity?**

---

## Data source

**Real and live:** [Wikimedia EventStreams](https://stream.wikimedia.org/v2/stream/recentchange), a public Server-Sent Events (SSE) feed of every change on every Wikimedia project. No API key is needed; Wikimedia only asks clients to send a descriptive `User-Agent`, which is kept in `.env`.

The producer keeps only **Wikipedia** (`*.wikipedia.org`) changes of type **`edit`** or **`new`** (changes that modify page text), and turns each raw change into a flat event with 14 fields:

| Field | Example | Role |
|---|---|---|
| `event_id` | `5f2c…` (UUID) | **unique id** |
| `event_time` | `2026-12-04T22:10:03Z` | **timestamp** (event time, UTC) |
| `wiki` | `enwiki` | **category**, also the Kafka message key |
| `language` | `en` | category |
| `change_type` | `edit` / `new` | category |
| `namespace` | `0` | 0 = article, 1 = talk, 2 = user page, … |
| `title` | `Dexter (TV series)` | page title |
| `user_name` | `SomeEditor` | editor |
| `is_bot` | `false` | bot or human |
| `is_minor` | `false` | minor-edit flag |
| `old_length`, `new_length` | `15230`, `15410` | page size in bytes |
| `bytes_changed` | `180` | **numeric**: bytes added (+) or removed (−) |
| `produced_at` | `2026-12-04T22:10:04Z` | when the producer sent it (used for latency) |

The stream never ends: the producer reconnects automatically (resuming with `Last-Event-ID`) if the connection drops, so it keeps producing without anyone touching it.

---

## System architecture

```mermaid
flowchart LR
    W["Wikimedia EventStreams<br/>(SSE: every change on every wiki)"] --> P["producer.py<br/>filter + reshape"]
    P -- "key = wiki" --> K[("Kafka topic<br/>wiki-edits<br/>3 partitions")]
    K -- "group: db-writer" --> C1["db_consumer.py<br/>store raw events"]
    K -- "group: stream-processor" --> C2["stream_processor.py<br/>1-min windows + alert rule"]
    K -- "group: anomaly-detector" --> C3["anomaly_detector.py<br/>rolling z-score model"]

    subgraph Laptop["Laptop: Docker + Python"]
        P
        K
        C1
        C2
        C3
    end

    subgraph Neon["PostgreSQL (Neon cloud)"]
        T1[("wiki_edits")]
        T2[("wiki_minute_stats")]
        T3[("wiki_alerts")]
        T4[("wiki_anomalies")]
    end

    C1 --> T1
    C2 --> T2
    C2 --> T3
    C3 --> T4
    Neon --> D["Streamlit dashboard<br/>(Streamlit Community Cloud)"]
```

**Why three consumer groups?** Each group has its own offsets, so the DB writer, the stream processor and the anomaly detector all read **every** event independently and never slow each other down. Adding a new consumer never requires changing the producer.

### Kafka design

- **Topic:** `wiki-edits` (3 partitions), created explicitly by the `kafka-init` service; auto-creation is disabled so a typo cannot create a new topic.
- **Message key:** `wiki` (e.g. `enwiki`). All edits from the same Wikipedia language edition land in the same partition in arrival order, which is exactly the grouping the stream processor and the anomaly detector use for their per-wiki results.
- **Trade-off:** `enwiki` (and, during bot runs, smaller wikis) is much busier than the rest, so one partition gets more traffic. With 3 partitions on one broker this is not a problem, but at scale a key such as `wiki + page title` would spread the load better.

### Components

| File | What it does |
|---|---|
| `docker-compose.yml` | Starts Kafka (KRaft mode, no Zookeeper), creates the topic, Kafka UI (http://localhost:8081) and a local PostgreSQL for development |
| `producer.py` | Reads the Wikimedia SSE stream, filters and reshapes each change, and writes it to Kafka with `key = wiki`. Waits for broker acknowledgement (`acks=all`) and reconnects on network errors |
| `db_consumer.py` | Group `db-writer`. Reads in batches of up to 500 and inserts them into `wiki_edits`. Offsets are committed **only after** the database commit (at-least-once), and `ON CONFLICT (event_id) DO NOTHING` makes re-delivered events harmless (idempotent writes) |
| `stream_processor.py` | Group `stream-processor`. **Derived result 1:** per-wiki totals in 1-minute tumbling windows by event time (`wiki_minute_stats`: edits, bot edits, new pages, bytes added/removed), upserted every 5 s so the current minute grows live. **Derived result 2:** an alert rule: a *human* edit to an *article* that adds or removes 10,000+ bytes (`wiki_alerts`) |
| `anomaly_detector.py` | Group `anomaly-detector`. **Extension B, sequential modeling** (see below) → `wiki_anomalies` |
| `dashboard.py` | Streamlit dashboard, auto-refresh every 5 s with `st.fragment(run_every=5)` |
| `db.py` | Shared connection helpers and table definitions; tables are created automatically on first run |

### Database tables

| Table | Written by | Grain |
|---|---|---|
| `wiki_edits` | `db_consumer.py` | one row per edit (columns match the event, plus `inserted_at`) |
| `wiki_minute_stats` | `stream_processor.py` | one row per (minute, wiki) |
| `wiki_alerts` | `stream_processor.py` | one row per large human edit to an article |
| `wiki_anomalies` | `anomaly_detector.py` | one row per (minute, wiki) flagged as unusual |

---

## Extension B: sequential modeling (anomaly detection)

For every Wikipedia, the per-minute edit counts form a sequence. `anomaly_detector.py` keeps the last **30 minutes** of that sequence for each wiki and, when a minute closes, computes

```
z = (edits this minute − rolling mean) / max(rolling std, 1)
```

A minute is flagged when the wiki has at least 10 minutes of history, at least 20 edits in that minute, and **z ≥ 3**. Each anomaly also stores the bot share, so the dashboard shows whether a burst was driven by bots or humans. Because every wiki is judged against **its own** normal, the model catches a jump from 0.4 to 28 edits/min on a small wiki as well as a jump from 160 to 209 on English Wikipedia, which a single fixed threshold could never do.

Stream-processing ideas used:

- **Event-time windows with a watermark.** A minute closes only when the watermark (the oldest "newest event time" across all partitions) is 15 s past its end, so slightly delayed events still count. Events that arrive after their minute closed are counted as late and skipped.
- **Replay by timestamp to warm up.** The model lives in memory. On start, the detector uses Kafka's `offsets_for_times` to rewind every partition 60 minutes and replays that history, so it is ready in seconds instead of learning from zero, and it does not need to commit offsets.

**Limitation:** a rolling baseline adapts. If a bot keeps editing at a high rate for more than 30 minutes, that rate becomes the new normal; the model flags the *start* of a burst, not its whole duration.

---

## The dashboard

- **5 summary numbers:** edits in the latest minute (from the stream processor's live window), edits in the selected window, bot share, large-edit alerts, and **end-to-end pipeline latency** (Wikipedia edit → row in the database).
- **4 charts:** edits per minute (humans vs bots), top 10 most active Wikipedias, content added vs removed per minute, and what kind of page is being edited (namespace).
- **Live alert feed** (derived result from part 4) with links to the Wikipedia pages.
- **Anomaly detection** section (extension B): table of flagged minutes and a per-wiki chart with anomalies marked.
- **Live / paused mode:** the producer and consumers run on my laptop. When no new edit has arrived for 2 minutes, the dashboard shows a "Pipeline paused" banner and anchors every time window to the last moment data arrived, so the page is never empty when the laptop is off. While the pipeline runs, it shows a green "Live" banner and updates every 5 seconds.

![Alerts and anomalies](docs/alerts_anomalies.png)

---

## Outcome

The pipeline ran end to end: an edit made on Wikipedia appeared on the dashboard in about **1 second** (measured pipeline latency 1.0–1.1 s with Neon as the database).

What the stream showed (December 4, 2026):

- **Volume:** about 600–700 Wikipedia edits per minute, or roughly 10 per second, from 155 language editions.
- **Bots do most of the work:** 62–69% of edits came from bots. The surprise was the most active Wikipedia: not English but **Tatar Wikipedia (`ttwiki`)**, where an automated bot run was making more edits than all humans on English Wikipedia combined.
- **Vandalism caught in real time:** the alert rule caught a page-blanking attack on *Dexter (TV series)* on English Wikipedia: **−45,806 bytes**, followed **7 seconds later** by **+45,806 bytes** when it was reverted. Later, *Canobie Lake Park* was blanked (−11,386 bytes) and restored by the anti-vandalism bot ClueBot NG **3 seconds** later.
- **Better alerts by looking at the data:** the first version of the rule also fired on users' personal sandboxes (`User:…/sandbox`, `Benutzer:…`), where large edits are normal. Limiting the rule to articles (`namespace = 0`) made the alerts much more meaningful.
- **Anomalies:** the model flagged a bot burst on **Azerbaijani Wikipedia (`azwiki`)**: 28 edits in one minute where about 0.4 were expected (z = 27.6, 96% bots). It also flagged a human-driven burst on Portuguese Wikipedia (36 vs 5.4 expected) and a level shift on Chinese Wikipedia, where the model marked the first minute of the jump and then adapted to the new level.
- **Fault tolerance:** during development the laptop's Wi-Fi dropped and the consumers crashed while reconnecting to the database. The reconnect logic now retries until the database is reachable again; because offsets are committed only after a successful write, no event is lost.



![Kafka UI: three consumer groups on one topic](docs/kafka_ui.png)

### Limitations and next steps

- **At-least-once, not exactly-once.** Raw events and alerts are idempotent (primary keys), but if the stream processor crashed between writing a window and committing its offsets, that 5-second batch could be counted twice. Kafka transactions or Apache Flink would give exactly-once results.
- **Not running 24/7.** Kafka and the consumers run on a laptop; hosting them on a cloud VM would keep the dashboard live permanently. The live/paused mode is the workaround.
- **Model:** the z-score assumes roughly normal counts. Edit counts are bursty, so a Poisson-based or seasonal model (time of day) would reduce false positives.

---

## How to run it

**Requirements:** Docker Desktop, Python 3.10–3.14.

```bash
# 1. Configuration
cp .env.example .env          # then set WIKI_USER_AGENT (and DATABASE_URL if you use Neon)

# 2. Kafka, Kafka UI and local PostgreSQL
docker compose up -d          # Kafka UI: http://localhost:8081

# 3. Python environment
python -m venv .venv
.venv\Scripts\activate        # macOS/Linux: source .venv/bin/activate
python -m pip install -r requirements.txt

# 4. Start each part in its own terminal
python producer.py
python db_consumer.py
python stream_processor.py
python anomaly_detector.py
streamlit run dashboard.py    # http://localhost:8501
```

### Deployment

- **Database:** [Neon](https://neon.tech) serverless PostgreSQL (AWS us-east-1). The consumers write to it through `DATABASE_URL` in `.env`.
- **Dashboard:** Streamlit Community Cloud, deployed from this repository (`dashboard.py`). The Neon connection string is stored in the app's **Secrets**, never in the repository.
