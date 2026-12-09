"""Streamlit Analytics Viewer querying the PulseLedger DuckDB lakehouse directly."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import requests
import streamlit as st

ROOT_DIR = Path(__file__).resolve().parents[1]
ANALYTICS_DIR = ROOT_DIR / "analytics-olap"
if str(ANALYTICS_DIR) not in sys.path:
    sys.path.insert(0, str(ANALYTICS_DIR))

from pulseledger_analytics import PulseLedgerAnalytics  # noqa: E402

st.set_page_config(page_title="PulseLedger Analytics", page_icon="⚡", layout="wide")

lake_dir = st.sidebar.text_input(
    "Lakehouse Directory",
    value=os.environ.get("PULSELEDGER_LAKE_DIR", str(ROOT_DIR / "data" / "lake")),
)
ingestor_url = st.sidebar.text_input(
    "Ingestor URL",
    value=os.environ.get("PULSELEDGER_INGESTOR_URL", "http://localhost:8080"),
)
z_threshold = st.sidebar.slider("Z-Score Threshold", min_value=1.5, max_value=5.0, value=2.5, step=0.1)

st.title("PulseLedger — Real-Time Hybrid Lakehouse")
st.caption("Java 21 Virtual Threads Ingestor + Embedded DuckDB OLAP (Zero Kafka / Zero Spark)")

col_ingest, col_lake = st.columns(2)

with col_ingest:
    st.subheader("Live Java Ingestor Telemetry")
    try:
        metrics_resp = requests.get(f"{ingestor_url.rstrip('/')}/metrics", timeout=2.0)
        metrics_resp.raise_for_status()
        m = metrics_resp.json()
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Total Ingested", f"{m['total_ingested']:,}")
        c2.metric("Total Flushed", f"{m['total_flushed']:,}")
        c3.metric("Buffer Depth", f"{m['buffer_depth']} / {m['buffer_capacity']}")
        c4.metric("Ingest Rate", f"{m['ingestion_rate_per_sec']:.1f} ev/s")
    except Exception as exc:
        st.info(f"Ingestor offline or unreachable at `{ingestor_url}` ({exc}). Showing lakehouse files only.")

engine = PulseLedgerAnalytics(lake_dir)
summary = engine.summary_stats()

with col_lake:
    st.subheader("DuckDB Lakehouse Summary")
    s1, s2, s3, s4 = st.columns(4)
    s1.metric("Lake Events", f"{summary['total_events']:,}")
    s2.metric("Sources", summary["distinct_sources"])
    s3.metric("Event Types", summary["distinct_event_types"])
    s4.metric("Date Partitions", summary["partition_count"])

st.divider()

hourly_df = engine.hourly_metrics()
daily_df = engine.daily_metrics()
anomalies_df = engine.detect_anomalies(z_threshold=z_threshold)

tab1, tab2, tab3 = st.tabs(["Aggregated Trends", f"Detected Anomalies ({len(anomalies_df)})", "Daily Summary"])

with tab1:
    if hourly_df.empty:
        st.warning("No lakehouse events found yet. Start the ingestor and run `scripts/simulate_events.py`.")
    else:
        st.subheader("Hourly Average Value by Source")
        pivot_df = hourly_df.pivot_table(
            index="event_hour", columns="source", values="avg_value", aggfunc="mean"
        )
        st.line_chart(pivot_df)
        st.dataframe(hourly_df, use_container_width=True)

with tab2:
    if anomalies_df.empty:
        st.success(f"No statistical anomalies exceeding |Z| > {z_threshold}.")
    else:
        st.error(f"Detected {len(anomalies_df)} anomalous event(s) with |Z-score| > {z_threshold}")
        st.dataframe(anomalies_df, use_container_width=True)

with tab3:
    if daily_df.empty:
        st.info("No daily metrics available yet.")
    else:
        st.dataframe(daily_df, use_container_width=True)
