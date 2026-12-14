from __future__ import annotations

import json
from pathlib import Path

from pulseledger_analytics import PulseLedgerAnalytics


def _write_ndjson(file_path: Path, records: list[dict]) -> None:
    file_path.parent.mkdir(parents=True, exist_ok=True)
    with file_path.open("w", encoding="utf-8") as fh:
        for record in records:
            fh.write(json.dumps(record) + "\n")


def test_empty_lakehouse_returns_empty_results(tmp_path: Path) -> None:
    engine = PulseLedgerAnalytics(tmp_path)
    summary = engine.summary_stats()
    assert summary["total_events"] == 0
    assert engine.hourly_metrics().empty
    assert engine.daily_metrics().empty
    assert engine.detect_anomalies().empty


def test_reads_hive_partitions_and_computes_aggregations(tmp_path: Path) -> None:
    _write_ndjson(
        tmp_path / "dt=2026-12-08" / "events-1.json",
        [
            {
                "event_id": "e1",
                "source": "checkout-api",
                "event_type": "latency_ms",
                "value": 100.0,
                "timestamp": "2026-12-08T10:15:00Z",
                "ingested_at": "2026-12-08T10:15:01Z",
                "attributes": {"region": "us-east"},
            },
            {
                "event_id": "e2",
                "source": "checkout-api",
                "event_type": "latency_ms",
                "value": 200.0,
                "timestamp": "2026-12-08T10:45:00Z",
                "ingested_at": "2026-12-08T10:45:01Z",
                "attributes": {"region": "us-east"},
            },
        ],
    )
    _write_ndjson(
        tmp_path / "dt=2026-12-09" / "events-2.json",
        [
            {
                "event_id": "e3",
                "source": "auth-svc",
                "event_type": "cpu_pct",
                "value": 42.5,
                "timestamp": "2026-12-09T01:05:00Z",
                "ingested_at": "2026-12-09T01:05:01Z",
                "attributes": {},
            }
        ],
    )

    engine = PulseLedgerAnalytics(tmp_path)
    summary = engine.summary_stats()
    assert summary["total_events"] == 3
    assert summary["distinct_sources"] == 2
    assert summary["partition_count"] == 2

    hourly = engine.hourly_metrics()
    assert len(hourly) == 2
    checkout_row = hourly[hourly["source"] == "checkout-api"].iloc[0]
    assert checkout_row["event_count"] == 2
    assert checkout_row["avg_value"] == 150.0
    assert checkout_row["min_value"] == 100.0
    assert checkout_row["max_value"] == 200.0
    assert checkout_row["p99_value"] >= checkout_row["p95_value"] >= checkout_row["min_value"]

    daily = engine.daily_metrics()
    assert len(daily) == 2
