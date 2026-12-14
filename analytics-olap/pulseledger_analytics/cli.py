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
    parser.add_argument(
        "--z-threshold",
        type=float,
        default=float(os.environ.get("PULSELEDGER_Z_THRESHOLD", "2.5")),
        help="Z-score anomaly threshold (default: 2.5 or PULSELEDGER_Z_THRESHOLD)",
    )
    parser.add_argument(
        "--min-samples",
        type=int,
        default=int(os.environ.get("PULSELEDGER_MIN_SAMPLES", "3")),
        help="Minimum cohort sample count before flagging anomalies (default: 3 or PULSELEDGER_MIN_SAMPLES)",
    )
    parser.add_argument(
        "--window-hours",
        type=int,
        default=None,
        help="Optional rolling lookback window in hours for baseline/anomaly scoring",
    )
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

    anomalies = engine.detect_anomalies(
        z_threshold=args.z_threshold,
        min_samples=args.min_samples,
        window_hours=args.window_hours,
    )
    print(
        f"\n=== Detected Anomalies (|z| > {args.z_threshold}, min_samples={args.min_samples}: "
        f"{len(anomalies)} rows) ==="
    )
    if not anomalies.empty:
        print(anomalies.head(20).to_string(index=False))


if __name__ == "__main__":
    main()
