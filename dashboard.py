"""
Streamlit dashboard: live view of Wikipedia edits flowing through the Kafka pipeline.

Reads three tables:
  wiki_edits         - raw events stored by db_consumer.py
  wiki_minute_stats  - per-minute totals computed by stream_processor.py
  wiki_alerts        - large-edit alerts raised by stream_processor.py

Live vs paused: the pipeline runs on a laptop. When no new edit has arrived for
LIVE_THRESHOLD_SECONDS, the dashboard shows the last time window before the
pipeline stopped, so the page is never empty.

Run locally:  streamlit run dashboard.py
"""
import os
from datetime import datetime
from urllib.parse import quote

import pandas as pd
import plotly.express as px
import streamlit as st
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv(override=True)   # .env always wins over variables already set in the terminal

st.set_page_config(page_title="Live Wikipedia Edits", page_icon="📝", layout="wide")

REFRESH_SECONDS = 5
LIVE_THRESHOLD_SECONDS = 120   # newest edit older than this -> pipeline is considered paused
LOCAL_TZ = "America/New_York"
HUMAN_COLOR = "#2E86AB"
BOT_COLOR = "#F18F01"

NAMESPACES = {
    0: "Article", 1: "Article talk", 2: "User page", 3: "User talk",
    4: "Wikipedia (project)", 6: "File", 10: "Template", 14: "Category", 118: "Draft",
}


# ---------- Database ----------

def get_database_url():
    """Streamlit Cloud keeps the URL in st.secrets; locally it comes from .env."""
    try:
        url = st.secrets["DATABASE_URL"]
    except Exception:
        url = os.getenv("DATABASE_URL")
    if not url:
        st.error("DATABASE_URL is not set (add it to .env or to Streamlit secrets).")
        st.stop()
    # SQLAlchemy needs the driver name to use psycopg 3
    if url.startswith("postgresql://"):
        url = url.replace("postgresql://", "postgresql+psycopg://", 1)
    return url


@st.cache_resource
def get_engine():
    # pre_ping/recycle: survive connections that the database closed while idle
    return create_engine(get_database_url(), pool_pre_ping=True, pool_recycle=300)


def query(sql, **params):
    with get_engine().connect() as conn:
        return pd.read_sql(text(sql), conn, params=params)


# ---------- Queries ----------
# Every time window ends at :anchor. Live: anchor = now. Paused: anchor = newest edit.

ANCHOR_SQL = "SELECT MAX(event_time) AS last_event, now() AS db_now FROM wiki_edits"

KPI_SQL = """
SELECT COUNT(*)                         AS edits,
       COALESCE(AVG(is_bot::int), 0)    AS bot_share,
       COUNT(DISTINCT wiki)             AS active_wikis
FROM wiki_edits
WHERE event_time >  CAST(:anchor AS timestamptz) - make_interval(mins => :minutes)
  AND event_time <= CAST(:anchor AS timestamptz)
"""

LATENCY_SQL = """
SELECT EXTRACT(EPOCH FROM AVG(inserted_at - event_time)) AS latency_s
FROM wiki_edits
WHERE event_time > CAST(:anchor AS timestamptz) - interval '1 minute'
  AND event_time <= CAST(:anchor AS timestamptz)
"""

LATEST_MINUTE_SQL = """
SELECT COALESCE(SUM(edit_count), 0) AS edits
FROM wiki_minute_stats
WHERE window_start = date_trunc('minute', CAST(:anchor AS timestamptz))
"""

ALERT_COUNT_SQL = """
SELECT COUNT(*) AS alerts
FROM wiki_alerts
WHERE event_time >  CAST(:anchor AS timestamptz) - make_interval(mins => :minutes)
  AND event_time <= CAST(:anchor AS timestamptz)
"""

TOTAL_ROWS_SQL = "SELECT COUNT(*) AS total FROM wiki_edits"

# Completed minutes only, so the still-filling latest minute does not look like a drop
PER_MINUTE_SQL = """
SELECT window_start,
       SUM(edit_count)    AS edits,
       SUM(bot_edits)     AS bot_edits,
       SUM(bytes_added)   AS bytes_added,
       SUM(bytes_removed) AS bytes_removed
FROM wiki_minute_stats
WHERE window_start >= CAST(:anchor AS timestamptz) - make_interval(mins => :minutes)
  AND window_start <  date_trunc('minute', CAST(:anchor AS timestamptz))
GROUP BY window_start
ORDER BY window_start
"""

TOP_WIKIS_SQL = """
SELECT wiki,
       SUM(edit_count) AS edits,
       SUM(bot_edits)  AS bot_edits
FROM wiki_minute_stats
WHERE window_start >= CAST(:anchor AS timestamptz) - make_interval(mins => :minutes)
  AND window_start <= CAST(:anchor AS timestamptz)
GROUP BY wiki
ORDER BY edits DESC
LIMIT 10
"""

NAMESPACE_SQL = """
SELECT namespace, COUNT(*) AS edits
FROM wiki_edits
WHERE event_time >  CAST(:anchor AS timestamptz) - make_interval(mins => :minutes)
  AND event_time <= CAST(:anchor AS timestamptz)
GROUP BY namespace
"""

ALERTS_SQL = """
SELECT event_time, wiki, alert_type, bytes_changed, title, user_name
FROM wiki_alerts
WHERE event_time >  CAST(:anchor AS timestamptz) - make_interval(mins => :minutes)
  AND event_time <= CAST(:anchor AS timestamptz)
ORDER BY event_time DESC
LIMIT 20
"""

LATEST_EDITS_SQL = """
SELECT event_time, wiki, change_type, title, user_name, is_bot, bytes_changed
FROM wiki_edits
ORDER BY event_time DESC
LIMIT 15
"""
ANOMALIES_SQL = """
SELECT window_start, wiki, edit_count, expected_edits, std_dev, z_score, bot_share
FROM wiki_anomalies
WHERE window_start >= CAST(:anchor AS timestamptz) - make_interval(mins => :minutes)
  AND window_start <= CAST(:anchor AS timestamptz)
ORDER BY window_start DESC, z_score DESC
LIMIT 30
"""

WIKI_SERIES_SQL = """
SELECT window_start, edit_count
FROM wiki_minute_stats
WHERE wiki = :wiki
  AND window_start >= CAST(:anchor AS timestamptz) - make_interval(mins => :minutes)
  AND window_start <  date_trunc('minute', CAST(:anchor AS timestamptz))
ORDER BY window_start
"""

# ---------- Helpers ----------

def to_local(series):
    return pd.to_datetime(series, utc=True).dt.tz_convert(LOCAL_TZ)


def page_url(wiki, title):
    """enwiki + 'Dexter (TV series)' -> https://en.wikipedia.org/wiki/Dexter_(TV_series)"""
    lang = wiki[:-4].replace("_", "-") if wiki.endswith("wiki") else wiki
    return f"https://{lang}.wikipedia.org/wiki/{quote((title or '').replace(' ', '_'))}"


# ---------- Page ----------

st.title("📝 Live Wikipedia Edits")
st.caption(
    "Every edit on every Wikipedia, streamed from Wikimedia EventStreams → Kafka → "
    "PostgreSQL. This page refreshes itself every few seconds."
)

with st.sidebar:
    st.header("Settings")
    minutes = st.selectbox("Time window", [5, 15, 30, 60], index=1,
                           format_func=lambda m: f"Last {m} minutes")
    st.markdown(
        "**Pipeline**\n\n"
        "1. `producer.py` reads the Wikimedia stream\n"
        "2. Kafka topic `wiki-edits` (key: `wiki`)\n"
        "3. `db_consumer.py` → table `wiki_edits`\n"
        "4. `stream_processor.py` → `wiki_minute_stats` + `wiki_alerts`\n"
        "5. This dashboard"
    )


@st.fragment(run_every=REFRESH_SECONDS)
def live_dashboard(minutes):
    # ----- Live or paused? -----
    anchor_row = query(ANCHOR_SQL).iloc[0]
    if pd.isna(anchor_row["last_event"]):
        st.info("Waiting for data... make sure the producer, db_consumer and stream_processor are running.")
        return

    last_event = pd.Timestamp(anchor_row["last_event"])
    db_now = pd.Timestamp(anchor_row["db_now"])
    seconds_since_last = (db_now - last_event).total_seconds()
    is_live = seconds_since_last < LIVE_THRESHOLD_SECONDS
    anchor = (db_now if is_live else last_event).to_pydatetime()

    if is_live:
        st.success(f"🟢 **Live**: the pipeline is running. Newest edit arrived "
                   f"{max(seconds_since_last, 0):.0f} s ago.")
    else:
        stopped_at = last_event.tz_convert(LOCAL_TZ).strftime("%b %d, %Y at %H:%M ET")
        st.warning(
            f"⏸️ **Pipeline paused.** The producer and consumers run on my laptop, and they "
            f"stopped on {stopped_at}. Below are the last {minutes} minutes of data before "
            f"that moment. While the pipeline runs, this page updates live every "
            f"{REFRESH_SECONDS} seconds."
        )

    p = {"anchor": anchor, "minutes": minutes}
    kpi = query(KPI_SQL, **p).iloc[0]
    latency = query(LATENCY_SQL, anchor=anchor).iloc[0]["latency_s"]
    latest_minute = int(query(LATEST_MINUTE_SQL, anchor=anchor).iloc[0]["edits"])
    alert_count = int(query(ALERT_COUNT_SQL, **p).iloc[0]["alerts"])
    total_rows = int(query(TOTAL_ROWS_SQL).iloc[0]["total"])

    # ----- Summary numbers -----
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Edits in the latest minute", f"{latest_minute:,}",
              help="From the stream processor's 1-minute window; grows live while the pipeline runs")
    c2.metric(f"Edits, last {minutes} min", f"{int(kpi['edits']):,}",
              help=f"Across {int(kpi['active_wikis'])} Wikipedias")
    c3.metric("Bot share", f"{kpi['bot_share'] * 100:.1f}%")
    c4.metric(f"Large-edit alerts, last {minutes} min", f"{alert_count:,}")
    c5.metric("Pipeline latency", "—" if pd.isna(latency) else f"{latency:.1f} s",
              help="Average time from the edit on Wikipedia to the row in our database")

    per_minute = query(PER_MINUTE_SQL, **p)
    if per_minute.empty:
        st.info("Not enough completed minutes yet. Charts appear after the first full minute.")
        return
    per_minute["window_start"] = to_local(per_minute["window_start"])

    # ----- Chart 1 + Chart 2 -----
    left, right = st.columns([3, 2])

    with left:
        st.subheader("Edits per minute: humans vs bots")
        pm = per_minute.assign(Humans=per_minute["edits"] - per_minute["bot_edits"],
                               Bots=per_minute["bot_edits"])
        long = pm.melt(id_vars="window_start", value_vars=["Humans", "Bots"],
                       var_name="Editor", value_name="Edits")
        fig = px.area(long, x="window_start", y="Edits", color="Editor",
                      color_discrete_map={"Humans": HUMAN_COLOR, "Bots": BOT_COLOR})
        fig.update_layout(xaxis_title="Minute (ET)", yaxis_title="Edits per minute",
                          legend_title=None, margin=dict(t=10, b=10), height=340)
        st.plotly_chart(fig, width="stretch", key="per_minute")

    with right:
        st.subheader("Top 10 most active Wikipedias")
        top = query(TOP_WIKIS_SQL, **p)
        top = top.assign(Humans=top["edits"] - top["bot_edits"], Bots=top["bot_edits"])
        long = top.melt(id_vars="wiki", value_vars=["Humans", "Bots"],
                        var_name="Editor", value_name="Edits")
        fig = px.bar(long, x="Edits", y="wiki", color="Editor", orientation="h",
                     color_discrete_map={"Humans": HUMAN_COLOR, "Bots": BOT_COLOR},
                     category_orders={"wiki": top["wiki"].tolist()})
        fig.update_layout(yaxis_title=None, legend_title=None,
                          margin=dict(t=10, b=10), height=340)
        st.plotly_chart(fig, width="stretch", key="top_wikis")

    # ----- Chart 3 + Chart 4 -----
    left, right = st.columns([3, 2])

    with left:
        st.subheader("Content added vs removed per minute")
        bytes_df = per_minute.assign(
            Added=per_minute["bytes_added"] / 1024,
            Removed=-per_minute["bytes_removed"] / 1024,
        )
        long = bytes_df.melt(id_vars="window_start", value_vars=["Added", "Removed"],
                             var_name="Change", value_name="KB")
        fig = px.bar(long, x="window_start", y="KB", color="Change", barmode="relative",
                     color_discrete_map={"Added": "#3BB273", "Removed": "#E15554"})
        fig.update_layout(xaxis_title="Minute (ET)", yaxis_title="Kilobytes",
                          legend_title=None, margin=dict(t=10, b=10), height=320)
        st.plotly_chart(fig, width="stretch", key="bytes")

    with right:
        st.subheader("What is being edited")
        ns = query(NAMESPACE_SQL, **p)
        ns["Page type"] = ns["namespace"].map(NAMESPACES).fillna("Other")
        ns = ns.groupby("Page type", as_index=False)["edits"].sum().sort_values("edits")
        fig = px.bar(ns, x="edits", y="Page type", orientation="h",
                     color_discrete_sequence=[HUMAN_COLOR])
        fig.update_layout(xaxis_title="Edits", yaxis_title=None,
                          margin=dict(t=10, b=10), height=320)
        st.plotly_chart(fig, width="stretch", key="namespaces")

    # ----- Derived result: alert feed -----
    st.subheader("🚨 Live alert feed: human edits of 10,000+ bytes to articles")
    st.caption("Raised by the stream processor. Large removals are often vandalism "
               "(page blanking); a matching large addition right after usually means it was reverted.")
    alerts = query(ALERTS_SQL, **p)
    if alerts.empty:
        st.write("No alerts in this time window.")
    else:
        alerts["Time (ET)"] = to_local(alerts["event_time"]).dt.strftime("%H:%M:%S")
        alerts["Page"] = [page_url(w, t) for w, t in zip(alerts["wiki"], alerts["title"])]
        alerts["Type"] = alerts["alert_type"].map(
            {"large_addition": "➕ Large addition", "large_removal": "➖ Large removal"})
        st.dataframe(
            alerts[["Time (ET)", "wiki", "Type", "bytes_changed", "title", "user_name", "Page"]],
            hide_index=True, width="stretch",
            column_config={
                "wiki": "Wiki",
                "bytes_changed": st.column_config.NumberColumn("Bytes changed", format="%+d"),
                "title": "Title",
                "user_name": "Editor",
                "Page": st.column_config.LinkColumn("Page", display_text="open ↗"),
            },
        )
    # ----- Extension B: anomaly detection -----
    anomaly_minutes = max(minutes, 60)   # anomalies are rare, so look back at least an hour
    st.subheader("🔍 Anomaly detection: unusual bursts of activity")
    st.caption(
        "Sequential model (anomaly_detector.py): for every Wikipedia it learns the normal "
        "edits per minute from the previous 30 minutes (rolling mean and standard deviation) "
        f"and flags a minute with a z-score of 3 or more. Showing the last {anomaly_minutes} minutes."
    )
    anomalies = query(ANOMALIES_SQL, anchor=anchor, minutes=anomaly_minutes)
    if anomalies.empty:
        st.write("No anomalies in this period: every Wikipedia is behaving normally.")
    else:
        anomalies["Minute (ET)"] = to_local(anomalies["window_start"])
        anomalies["Driven by"] = pd.cut(anomalies["bot_share"], [-0.01, 0.2, 0.8, 1.0],
                                        labels=["Humans", "Mixed", "Bots"]).astype(str)
        left, right = st.columns([2, 3])

        with left:
            table = anomalies.assign(Minute=anomalies["Minute (ET)"].dt.strftime("%H:%M"))
            st.dataframe(
                table[["Minute", "wiki", "edit_count", "expected_edits", "z_score", "Driven by"]],
                hide_index=True, width="stretch", height=320,
                column_config={
                    "wiki": "Wiki",
                    "edit_count": "Edits",
                    "expected_edits": st.column_config.NumberColumn("Expected", format="%.1f"),
                    "z_score": st.column_config.NumberColumn("z-score", format="%.1f"),
                },
            )

        with right:
            wiki = st.selectbox("Wiki to inspect", anomalies["wiki"].unique().tolist(),
                                key="anomaly_wiki")
            series = query(WIKI_SERIES_SQL, wiki=wiki, anchor=anchor, minutes=anomaly_minutes)
            series["window_start"] = to_local(series["window_start"])
            flagged = anomalies[anomalies["wiki"] == wiki]
            fig = px.line(series, x="window_start", y="edit_count", markers=True,
                          color_discrete_sequence=[HUMAN_COLOR])
            fig.add_scatter(x=flagged["Minute (ET)"], y=flagged["edit_count"], mode="markers",
                            name="Anomaly", marker=dict(color="#E15554", size=14, symbol="x"))
            fig.update_layout(xaxis_title="Minute (ET)", yaxis_title=f"Edits per minute ({wiki})",
                              margin=dict(t=10, b=10), height=290)
            st.plotly_chart(fig, width="stretch", key="anomaly_chart")

    # ----- Latest raw events -----
    with st.expander("Latest edits stored by the DB consumer"):
        latest = query(LATEST_EDITS_SQL)
        latest["event_time"] = to_local(latest["event_time"]).dt.strftime("%H:%M:%S")
        st.dataframe(latest, hide_index=True, width="stretch")

    st.caption(f"Total edits stored: {total_rows:,} · "
               f"Last refresh: {datetime.now().astimezone().strftime('%H:%M:%S')}")


live_dashboard(minutes)