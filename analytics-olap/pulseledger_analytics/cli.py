"""CLI entrypoint for inspecting PulseLedger DuckDB lakehouse aggregations and anomalies."""

from __future__ import annotations

import argparse
import os

from pulseledger_analytics.engine import PulseLedgerAnalytics


def main() -> None:
    parser = argparse.ArgumentParser(description="Run PulseLedger DuckDB OLAP & anomaly queries")
    parser.add_argument(
        "--lake-dir",
        default=os.environ.get("PULSELEDGER_LAKE_DIR", "../data/lake"),
        help="Path to Hive-partitioned lakehouse root directory",
    )
    parser.add_argument("--z-threshold", type=float, default=2.5, help="Z-score anomaly threshold")
    args = parser.parse_args()

    engine = PulseLedgerAnalytics(args.lake_dir)
    summary = engine.summary_stats()
    print("=== PulseLedger Lakehouse Summary ===")
    for key, val in summary.items():
        print(f"  {key}: {val}")

    hourly = engine.hourly_metrics()
    print(f"\n=== Hourly Metrics ({len(hourly)} rows) ===")
    if not hourly.empty:
        print(hourly.head(15).to_string(index=False))

    anomalies = engine.detect_anomalies(z_threshold=args.z_threshold)
    print(f"\n=== Detected Anomalies (|z| > {args.z_threshold}: {len(anomalies)} rows) ===")
    if not anomalies.empty:
        print(anomalies.head(20).to_string(index=False))


if __name__ == "__main__":
    main()
