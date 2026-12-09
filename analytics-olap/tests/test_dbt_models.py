from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import duckdb


def test_dbt_run_and_test_against_lakehouse(tmp_path: Path) -> None:
    lake_dir = tmp_path / "lake"
    part_dir = lake_dir / "dt=2026-12-09"
    part_dir.mkdir(parents=True, exist_ok=True)

    records = [
        {
            "event_id": f"evt-{i}",
            "source": "edge-gateway",
            "event_type": "latency_ms",
            "value": 20.0 + (i % 2),
            "timestamp": f"2026-12-09T03:{i:02d}:00Z",
            "ingested_at": f"2026-12-09T03:{i:02d}:01Z",
            "attributes": {"region": "eu-west-1"},
        }
        for i in range(20)
    ]
    records.append(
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

    with (part_dir / "events-dbt.json").open("w", encoding="utf-8") as fh:
        for rec in records:
            fh.write(json.dumps(rec) + "\n")

    duckdb_path = tmp_path / "test_pulseledger.duckdb"
    dbt_project_dir = Path(__file__).resolve().parents[1] / "dbt_project"

    env = os.environ.copy()
    env["PULSELEDGER_LAKE_DIR"] = lake_dir.as_posix()
    env["PULSELEDGER_DUCKDB_PATH"] = duckdb_path.as_posix()

    dbt_bin = Path(sys.executable).with_name("dbt.exe" if os.name == "nt" else "dbt")
    dbt_cmd = [str(dbt_bin)] if dbt_bin.exists() else [sys.executable, "-m", "dbt.cli.main"]

    run_res = subprocess.run(
        [*dbt_cmd, "run", "--profiles-dir", str(dbt_project_dir), "--project-dir", str(dbt_project_dir)],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert run_res.returncode == 0, f"dbt run failed:\n{run_res.stdout}\n{run_res.stderr}"

    test_res = subprocess.run(
        [*dbt_cmd, "test", "--profiles-dir", str(dbt_project_dir), "--project-dir", str(dbt_project_dir)],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert test_res.returncode == 0, f"dbt test failed:\n{test_res.stdout}\n{test_res.stderr}"

    with duckdb.connect(str(duckdb_path), read_only=True) as con:
        hourly_count = con.execute("SELECT COUNT(*) FROM mart_hourly_metrics").fetchone()[0]
        anomaly_ids = [r[0] for r in con.execute("SELECT event_id FROM mart_anomalies").fetchall()]

    assert hourly_count >= 1
    assert "evt-anomaly" in anomaly_ids
