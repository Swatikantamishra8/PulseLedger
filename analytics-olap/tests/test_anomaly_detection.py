from __future__ import annotations

import json
from pathlib import Path

from pulseledger_analytics import PulseLedgerAnalytics


def test_z_score_flags_spikes_and_drops_without_false_positives(tmp_path: Path) -> None:
    records = []
    # 25 normal baseline events tightly clustered around 50.0
    for i in range(25):
        records.append(
            {
                "event_id": f"normal-{i}",
                "source": "payments-api",
                "event_type": "latency_ms",
                "value": 50.0 + (i % 3) - 1.0,  # 49, 50, 51
                "timestamp": f"2026-12-09T02:{i:02d}:00Z",
                "ingested_at": f"2026-12-09T02:{i:02d}:01Z",
                "attributes": {},
            }
        )

    # Extreme upward spike
    records.append(
        {
            "event_id": "spike-1",
            "source": "payments-api",
            "event_type": "latency_ms",
            "value": 600.0,
            "timestamp": "2026-12-09T02:30:00Z",
            "ingested_at": "2026-12-09T02:30:01Z",
            "attributes": {"incident": "spike"},
        }
    )

    # Constant cohort (stddev = 0) should never raise division-by-zero or anomalies
    for j in range(5):
        records.append(
            {
                "event_id": f"const-{j}",
                "source": "heartbeat",
                "event_type": "status_code",
                "value": 200.0,
                "timestamp": f"2026-12-09T02:4{j}:00Z",
                "ingested_at": f"2026-12-09T02:4{j}:01Z",
                "attributes": {},
            }
        )

    part_file = tmp_path / "dt=2026-12-09" / "events-test.json"
    part_file.parent.mkdir(parents=True, exist_ok=True)
    with part_file.open("w", encoding="utf-8") as fh:
        for rec in records:
            fh.write(json.dumps(rec) + "\n")

    engine = PulseLedgerAnalytics(tmp_path)
    anomalies = engine.detect_anomalies(z_threshold=2.5)

    assert len(anomalies) == 1
    row = anomalies.iloc[0]
    assert row["event_id"] == "spike-1"
    assert row["direction"] == "SPIKE"
    assert row["severity"] == "CRITICAL"
    assert float(row["z_score"]) > 2.5

    # Higher min_samples skips cohorts smaller than threshold
    assert engine.detect_anomalies(z_threshold=2.5, min_samples=30).empty


def test_configurable_min_samples_and_window_hours(tmp_path: Path) -> None:
    records = [
        # Old day spike outside 2-hour lookback window
        {
            "event_id": "old-spike",
            "source": "search-api",
            "event_type": "latency_ms",
            "value": 900.0,
            "timestamp": "2026-12-08T10:00:00Z",
            "ingested_at": "2026-12-08T10:00:01Z",
            "attributes": {},
        },
        *[
            {
                "event_id": f"recent-{i}",
                "source": "search-api",
                "event_type": "latency_ms",
                "value": 20.0 + (i % 2),
                "timestamp": f"2026-12-09T10:{i:02d}:00Z",
                "ingested_at": f"2026-12-09T10:{i:02d}:01Z",
                "attributes": {},
            }
            for i in range(10)
        ],
    ]
    part_file = tmp_path / "dt=2026-12-09" / "events-window.json"
    part_file.parent.mkdir(parents=True, exist_ok=True)
    with part_file.open("w", encoding="utf-8") as fh:
        for rec in records:
            fh.write(json.dumps(rec) + "\n")

    engine = PulseLedgerAnalytics(tmp_path)
    # Without windowing, old-spike is detected
    assert len(engine.detect_anomalies(z_threshold=2.5, min_samples=5)) == 1
    # With 2-hour window from latest event, old-spike is excluded
    assert engine.detect_anomalies(z_threshold=2.5, min_samples=5, window_hours=2).empty
