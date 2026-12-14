"""Embedded DuckDB lakehouse query & statistical anomaly engine."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb

try:
    import pandas as pd
except (ImportError, OSError):
    pd = None  # Fallback to pure-Python table when pandas native DLLs are unavailable


class _RowProxy(dict):
    """Dict row supporting subscript access."""


class _IlocAccessor:
    def __init__(self, rows: list[_RowProxy]) -> None:
        self._rows = rows

    def __getitem__(self, index: int) -> _RowProxy:
        return self._rows[index]


class _ColumnSeries:
    def __init__(self, values: list[Any]) -> None:
        self._values = values

    def __eq__(self, other: Any) -> list[bool]:  # type: ignore[override]
        return [v == other for v in self._values]


class _FallbackDataFrame:
    """Minimal pandas.DataFrame-compatible container using DuckDB fetchall() directly."""

    def __init__(self, rows: list[dict[str, Any]], columns: list[str]) -> None:
        self.columns = list(columns)
        self._rows = [_RowProxy(r) for r in rows]

    @property
    def empty(self) -> bool:
        return len(self._rows) == 0

    @property
    def iloc(self) -> _IlocAccessor:
        return _IlocAccessor(self._rows)

    def __len__(self) -> int:
        return len(self._rows)

    def __getitem__(self, key: Any) -> Any:
        if isinstance(key, str):
            return _ColumnSeries([r.get(key) for r in self._rows])
        if isinstance(key, list):
            filtered = [r for r, keep in zip(self._rows, key) if keep]
            return _FallbackDataFrame(filtered, self.columns)
        raise KeyError(key)

    def head(self, n: int = 5) -> _FallbackDataFrame:
        return _FallbackDataFrame(self._rows[:n], self.columns)

    def to_string(self, index: bool = True) -> str:
        if self.empty:
            return f"Empty DataFrame\nColumns: {self.columns}"
        lines = ["  ".join(self.columns)]
        for idx, row in enumerate(self._rows):
            prefix = f"{idx}  " if index else ""
            lines.append(prefix + "  ".join(str(row.get(c, "")) for c in self.columns))
        return "\n".join(lines)


def _make_empty_frame(columns: list[str]) -> Any:
    if pd is not None:
        return pd.DataFrame(columns=columns)
    return _FallbackDataFrame([], columns)


class PulseLedgerAnalytics:
    """Queries Hive-partitioned NDJSON/Parquet lakehouse files directly with embedded DuckDB."""

    def __init__(self, lake_dir: str | Path, db_path: str = ":memory:") -> None:
        self.lake_dir = Path(lake_dir).resolve()
        self.db_path = db_path

    def _lake_glob(self) -> tuple[str | None, str]:
        """Returns (glob_pattern, format_kind) if data files exist, else (None, 'json')."""
        if not self.lake_dir.exists():
            return None, "json"

        json_files = list(self.lake_dir.rglob("*.json"))
        if json_files:
            pattern = (self.lake_dir / "**" / "*.json").as_posix()
            return pattern, "json"

        parquet_files = list(self.lake_dir.rglob("*.parquet"))
        if parquet_files:
            pattern = (self.lake_dir / "**" / "*.parquet").as_posix()
            return pattern, "parquet"

        return None, "json"

    def _source_relation_sql(self, pattern: str, fmt: str) -> str:
        safe_pattern = pattern.replace("'", "''")
        if fmt == "parquet":
            reader = f"read_parquet('{safe_pattern}', hive_partitioning = true, union_by_name = true)"
        else:
            reader = (
                f"read_json('{safe_pattern}', format = 'newline_delimited', "
                f"hive_partitioning = true, union_by_name = true)"
            )
        return f"""
        SELECT
            CAST(event_id AS VARCHAR) AS event_id,
            CAST(source AS VARCHAR) AS source,
            CAST(event_type AS VARCHAR) AS event_type,
            CAST(value AS DOUBLE) AS value,
            CAST(timestamp AS TIMESTAMPTZ) AS event_ts,
            DATE_TRUNC('hour', CAST(timestamp AS TIMESTAMPTZ)) AS event_hour,
            CAST(dt AS DATE) AS dt
        FROM {reader}
        """

    def _query_df(self, sql_builder: Any, empty_columns: list[str]) -> Any:
        pattern, fmt = self._lake_glob()
        if pattern is None:
            return _make_empty_frame(empty_columns)

        source_sql = self._source_relation_sql(pattern, fmt)
        query = sql_builder(source_sql)
        with duckdb.connect(self.db_path) as con:
            cur = con.execute(query)
            if pd is not None:
                return cur.fetchdf()
            cols = [desc[0] for desc in (cur.description or [])]
            rows = [dict(zip(cols, rec)) for rec in cur.fetchall()]
            return _FallbackDataFrame(rows, cols)

    def summary_stats(self) -> dict[str, Any]:
        """Returns overall lakehouse row counts, partition dates, and time range."""
        pattern, fmt = self._lake_glob()
        if pattern is None:
            return {
                "total_events": 0,
                "distinct_sources": 0,
                "distinct_event_types": 0,
                "partition_count": 0,
                "earliest_event": None,
                "latest_event": None,
            }

        src = self._source_relation_sql(pattern, fmt)
        query = f"""
            WITH raw_events AS ({src})
            SELECT
                COUNT(*) AS total_events,
                COUNT(DISTINCT source) AS distinct_sources,
                COUNT(DISTINCT event_type) AS distinct_event_types,
                COUNT(DISTINCT dt) AS partition_count,
                MIN(event_ts) AS earliest_event,
                MAX(event_ts) AS latest_event
            FROM raw_events
        """
        with duckdb.connect(self.db_path) as con:
            row = con.execute(query).fetchone()

        if row is None or int(row[0]) == 0:
            return {
                "total_events": 0,
                "distinct_sources": 0,
                "distinct_event_types": 0,
                "partition_count": 0,
                "earliest_event": None,
                "latest_event": None,
            }
        return {
            "total_events": int(row[0]),
            "distinct_sources": int(row[1]),
            "distinct_event_types": int(row[2]),
            "partition_count": int(row[3]),
            "earliest_event": str(row[4]) if row[4] is not None else None,
            "latest_event": str(row[5]) if row[5] is not None else None,
        }

    def hourly_metrics(self) -> Any:
        """Computes hourly KPIs grouped by (dt, event_hour, source, event_type)."""
        cols = [
            "dt",
            "event_hour",
            "source",
            "event_type",
            "event_count",
            "avg_value",
            "min_value",
            "max_value",
            "stddev_value",
            "p95_value",
            "p99_value",
        ]
        return self._query_df(
            lambda src: f"""
            WITH raw_events AS ({src})
            SELECT
                dt,
                event_hour,
                source,
                event_type,
                COUNT(*) AS event_count,
                ROUND(AVG(value), 4) AS avg_value,
                MIN(value) AS min_value,
                MAX(value) AS max_value,
                ROUND(COALESCE(STDDEV_SAMP(value), 0.0), 4) AS stddev_value,
                ROUND(QUANTILE_CONT(value, 0.95), 4) AS p95_value,
                ROUND(QUANTILE_CONT(value, 0.99), 4) AS p99_value
            FROM raw_events
            GROUP BY dt, event_hour, source, event_type
            ORDER BY event_hour DESC, source, event_type
            """,
            cols,
        )

    def daily_metrics(self) -> Any:
        """Computes daily KPIs grouped by (dt, source, event_type)."""
        cols = [
            "dt",
            "source",
            "event_type",
            "event_count",
            "avg_value",
            "min_value",
            "max_value",
            "stddev_value",
            "p95_value",
            "p99_value",
        ]
        return self._query_df(
            lambda src: f"""
            WITH raw_events AS ({src})
            SELECT
                dt,
                source,
                event_type,
                COUNT(*) AS event_count,
                ROUND(AVG(value), 4) AS avg_value,
                MIN(value) AS min_value,
                MAX(value) AS max_value,
                ROUND(COALESCE(STDDEV_SAMP(value), 0.0), 4) AS stddev_value,
                ROUND(QUANTILE_CONT(value, 0.95), 4) AS p95_value,
                ROUND(QUANTILE_CONT(value, 0.99), 4) AS p99_value
            FROM raw_events
            GROUP BY dt, source, event_type
            ORDER BY dt DESC, source, event_type
            """,
            cols,
        )

    def detect_anomalies(
        self,
        z_threshold: float = 2.5,
        min_samples: int = 3,
        window_hours: int | None = None,
    ) -> Any:
        """Flags events with |Z-score| > z_threshold within each (source, event_type) cohort."""
        cols = [
            "event_id",
            "dt",
            "event_ts",
            "source",
            "event_type",
            "value",
            "baseline_mean",
            "baseline_stddev",
            "z_score",
            "direction",
            "severity",
        ]
        window_filter = ""
        if window_hours is not None and window_hours > 0:
            window_filter = (
                f"WHERE event_ts >= (SELECT MAX(event_ts) - INTERVAL '{int(window_hours)} hours' FROM all_events)"
            )
        return self._query_df(
            lambda src: f"""
            WITH all_events AS ({src}),
            raw_events AS (
                SELECT * FROM all_events
                {window_filter}
            ),
            cohort_stats AS (
                SELECT
                    source,
                    event_type,
                    COUNT(*) AS sample_count,
                    AVG(value) AS baseline_mean,
                    STDDEV_SAMP(value) AS baseline_stddev
                FROM raw_events
                GROUP BY source, event_type
            ),
            scored AS (
                SELECT
                    r.event_id,
                    r.dt,
                    r.event_ts,
                    r.source,
                    r.event_type,
                    r.value,
                    ROUND(c.baseline_mean, 4) AS baseline_mean,
                    ROUND(c.baseline_stddev, 4) AS baseline_stddev,
                    ROUND((r.value - c.baseline_mean) / c.baseline_stddev, 4) AS z_score
                FROM raw_events r
                JOIN cohort_stats c
                  ON r.source = c.source
                 AND r.event_type = c.event_type
                WHERE c.sample_count >= {int(min_samples)}
                  AND c.baseline_stddev IS NOT NULL
                  AND c.baseline_stddev > 0
            )
            SELECT
                event_id,
                dt,
                event_ts,
                source,
                event_type,
                value,
                baseline_mean,
                baseline_stddev,
                z_score,
                CASE WHEN z_score >= 0 THEN 'SPIKE' ELSE 'DROP' END AS direction,
                CASE WHEN ABS(z_score) >= 4.0 THEN 'CRITICAL' ELSE 'WARNING' END AS severity
            FROM scored
            WHERE ABS(z_score) > {float(z_threshold)}
            ORDER BY ABS(z_score) DESC, event_ts DESC
            """,
            cols,
        )

    def recent_events(self, limit: int = 50) -> Any:
        """Returns the most recent events from the lakehouse."""
        cols = ["event_id", "dt", "event_ts", "source", "event_type", "value"]
        return self._query_df(
            lambda src: f"""
            WITH raw_events AS ({src})
            SELECT event_id, dt, event_ts, source, event_type, value
            FROM raw_events
            ORDER BY event_ts DESC
            LIMIT {int(limit)}
            """,
            cols,
        )
