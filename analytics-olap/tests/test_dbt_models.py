from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import duckdb


def _run_dbt(cmd: list[str], env: dict[str, str], dbt_project_dir: Path) -> None:
    res = subprocess.run(
        [*cmd, "--profiles-dir", str(dbt_project_dir), "--project-dir", str(dbt_project_dir)],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"dbt {' '.join(cmd)} failed:\n{res.stdout}\n{res.stderr}"


def test_dbt_incremental_run_and_test_across_partitions(tmp_path: Path) -> None:
    lake_dir = tmp_path / "lake"
    day1_dir = lake_dir / "dt=2026-12-08"
    day1_dir.mkdir(parents=True, exist_ok=True)

    day1_records = [
        {
            "event_id": f"evt-d1-{i}",
            "source": "edge-gateway",
            "event_type": "latency_ms",
            "value": 20.0 + (i % 2),
            "timestamp": f"2026-12-08T03:{i:02d}:00Z",
            "ingested_at": f"2026-12-08T03:{i:02d}:01Z",
            "attributes": {"region": "eu-west-1"},
        }
        for i in range(15)
    ]
    with (day1_dir / "events-d1.json").open("w", encoding="utf-8") as fh:
        for rec in day1_records:
            fh.write(json.dumps(rec) + "\n")

    duckdb_path = tmp_path / "test_pulseledger.duckdb"
    dbt_project_dir = Path(__file__).resolve().parents[1] / "dbt_project"

    env = os.environ.copy()
    env["PULSELEDGER_LAKE_DIR"] = lake_dir.as_posix()
    env["PULSELEDGER_DUCKDB_PATH"] = duckdb_path.as_posix()

    dbt_bin = Path(sys.executable).with_name("dbt.exe" if os.name == "nt" else "dbt")
    dbt_base = [str(dbt_bin)] if dbt_bin.exists() else [sys.executable, "-m", "dbt.cli.main"]

    # Initial load: dt=2026-12-08
    _run_dbt([*dbt_base, "run"], env, dbt_project_dir)

    # Incremental load: add dt=2026-12-09 with an anomaly spike
    day2_dir = lake_dir / "dt=2026-12-09"
    day2_dir.mkdir(parents=True, exist_ok=True)
    day2_records = [
        {
            "event_id": f"evt-d2-{i}",
            "source": "edge-gateway",
            "event_type": "latency_ms",
            "value": 21.0 + (i % 2),
            "timestamp": f"2026-12-09T03:{i:02d}:00Z",
            "ingested_at": f"2026-12-09T03:{i:02d}:01Z",
            "attributes": {"region": "eu-west-1"},
        }
        for i in range(10)
    ]
    day2_records.append(
        {
            "event_id": "evt-anomaly",
            "source": "edge-gateway",
            "event_type": "latency_ms",
            "value": 450.0,
            "timestamp": "2026-12-09T03:25:00Z",
            "ingested_at": "2026-12-09T03:25:01Z",
            "attributes": {"region": "eu-west-1"},
        }
    )
    with (day2_dir / "events-d2.json").open("w", encoding="utf-8") as fh:
        for rec in day2_records:
            fh.write(json.dumps(rec) + "\n")

    # Run incrementally twice to prove idempotency (no duplicate rows)
    _run_dbt([*dbt_base, "run"], env, dbt_project_dir)
    _run_dbt([*dbt_base, "run"], env, dbt_project_dir)
    _run_dbt([*dbt_base, "test"], env, dbt_project_dir)

    with duckdb.connect(str(duckdb_path), read_only=True) as con:
        staged_count = con.execute("SELECT COUNT(*) FROM stg_events").fetchone()[0]
        hourly_rows = con.execute(
            "SELECT COUNT(*), MIN(p99_value >= p95_value) FROM mart_hourly_metrics"
        ).fetchone()
        anomaly_ids = [r[0] for r in con.execute("SELECT event_id FROM mart_anomalies").fetchall()]

    assert staged_count == 26
    assert hourly_rows[0] == 2
    assert hourly_rows[1] is True
    assert "evt-anomaly" in anomaly_ids
