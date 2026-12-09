"""Terminal CLI report displaying live ingestion stats, DuckDB aggregations, and anomalies."""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen
import json

ROOT_DIR = Path(__file__).resolve().parents[1]
ANALYTICS_DIR = ROOT_DIR / "analytics-olap"
if str(ANALYTICS_DIR) not in sys.path:
    sys.path.insert(0, str(ANALYTICS_DIR))

from pulseledger_analytics import PulseLedgerAnalytics  # noqa: E402


def _fetch_ingestor_metrics(ingestor_url: str) -> dict | None:
    try:
        with urlopen(f"{ingestor_url.rstrip('/')}/metrics", timeout=2.0) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except (URLError, TimeoutError, ValueError):
        return None


def main() -> None:
    parser = argparse.ArgumentParser(description="PulseLedger Terminal Analytics Report")
    parser.add_argument(
        "--lake-dir",
        default=os.environ.get("PULSELEDGER_LAKE_DIR", str(ROOT_DIR / "data" / "lake")),
        help="Path to Hive-partitioned lakehouse root",
    )
    parser.add_argument(
        "--ingestor-url",
        default=os.environ.get("PULSELEDGER_INGESTOR_URL", "http://localhost:8080"),
        help="Base URL of Java 21 ingestion service",
    )
    parser.add_argument("--z-threshold", type=float, default=2.5, help="Z-score anomaly threshold")
    args = parser.parse_args()

    print("=" * 72)
    print("PulseLedger — Live Hybrid Ingestion & DuckDB OLAP Report")
    print("=" * 72)

    metrics = _fetch_ingestor_metrics(args.ingestor_url)
    print("\n[1] Java 21 Ingestor Metrics")
    if metrics:
        print(
            f"  ingested={metrics['total_ingested']} | flushed={metrics['total_flushed']} | "
            f"rejected={metrics['total_rejected']} | buffer={metrics['buffer_depth']}/{metrics['buffer_capacity']} | "
            f"rate={metrics['ingestion_rate_per_sec']} events/s"
        )
    else:
        print(f"  (Ingestor unreachable at {args.ingestor_url}; reading lakehouse directly)")

    engine = PulseLedgerAnalytics(args.lake_dir)
    summary = engine.summary_stats()
    print("\n[2] Lakehouse Summary")
    print(
        f"  events={summary['total_events']} | sources={summary['distinct_sources']} | "
        f"event_types={summary['distinct_event_types']} | partitions={summary['partition_count']}"
    )

    hourly = engine.hourly_metrics()
    print(f"\n[3] Hourly Aggregations ({len(hourly)} cohort-hour rows)")
    if not hourly.empty:
        print(hourly.head(10).to_string(index=False))

    anomalies = engine.detect_anomalies(z_threshold=args.z_threshold)
    print(f"\n[4] Statistical Anomalies (|Z| > {args.z_threshold}: {len(anomalies)} flagged)")
    if not anomalies.empty:
        print(anomalies.head(15).to_string(index=False))
    else:
        print("  No anomalies detected.")
    print()


if __name__ == "__main__":
    main()
