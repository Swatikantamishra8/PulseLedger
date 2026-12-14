# PulseLedger Technical Specification (Phase 1)

## 1. Architectural Thesis

Traditional real-time telemetry stacks force small and mid-scale teams to operate **Kafka + ZooKeeper/KRaft + Spark/Flink + ClickHouse/Snowflake**—hundreds of megabytes to gigabytes of JVM/cluster overhead just to ingest operational events and run analytical aggregations.

PulseLedger collapses this stack into **two composable binaries sharing an open file-based lakehouse**:
1. **Write Path (`ingestion-java/`):** Java 21 with Project Loom **Virtual Threads** handles massive concurrent HTTP connections without reactive callback complexity, staging validated events in a lock-safe bounded ring/batch buffer and flushing sequentially to Hive-partitioned files.
2. **Read Path (`analytics-olap/` + `dashboard/`):** **DuckDB** queries those partitioned NDJSON/Parquet files directly in-process via zero-copy vectorized scans (`read_json` / `read_parquet` with `hive_partitioning=true`), while **dbt-duckdb** materializes staging and mart tables (hourly/daily KPIs and Z-score anomalies).

---

## 2. Event Contract (`POST /api/v1/events`)

### Request JSON Schema
```json
{
  "event_id": "evt-9f3c21a0",
  "source": "checkout-api",
  "event_type": "latency_ms",
  "value": 142.5,
  "timestamp": "2026-12-09T02:45:12.340Z",
  "attributes": {
    "region": "ap-south-1",
    "status": "200",
    "pod": "checkout-7b9d"
  }
}
```

| Field | Type | Constraints | Notes |
| --- | --- | --- | --- |
| `event_id` | `string` | Optional (auto-generated UUID if blank) | Idempotency/trace identifier |
| `source` | `string` | Required, non-blank | Originating service or sensor |
| `event_type` | `string` | Required, non-blank | Metric or domain event category |
| `value` | `double` | Required, finite number | Primary numeric measurement |
| `timestamp` | `ISO-8601 UTC` | Optional (defaults to server `Instant.now()`) | Determines `dt=YYYY-MM-DD` partition |
| `attributes` | `map<string, string>` | Optional (defaults to `{}`) | Arbitrary low/high-cardinality tags |

### Response (`202 Accepted`)
```json
{
  "status": "ACCEPTED",
  "event_id": "evt-9f3c21a0",
  "partition": "dt=2026-12-09",
  "buffer_depth": 42
}
```

### Operational Endpoints
- `GET /health`: Returns service status (`UP`), Java runtime version, virtual thread scheduler flag, lake path, and current buffer depth.
- `GET /metrics`: Returns JSON telemetry:
  - `total_ingested`: cumulative accepted events
  - `total_flushed`: cumulative events persisted to disk
  - `total_rejected`: cumulative events rejected due to buffer saturation
  - `total_batches_flushed`: number of partition file writes completed
  - `buffer_depth` / `buffer_capacity`: current occupancy and ring capacity
  - `ingestion_rate_per_sec`: rolling events/sec since startup (and 10s window rate)
  - `last_flush_timestamp`: ISO-8601 timestamp of most recent batch write

---

## 3. Ingestion Buffering Protocol

```
HTTP Request (Virtual Thread)
   │
   ▼
Bean Validation & Timestamp Normalization
   │
   ▼
BoundedRingBuffer (ReentrantLock, fixed ring capacity C)
   ├── If full -> reject (429 Too Many Requests) & increment total_rejected
   └── If space -> append to ring slot & notify flusher if batch >= M
          │
          ▼ (Virtual-Thread Flusher Loop: every N ms OR size >= M)
   Drain up to M events -> Group by UTC date (dt=YYYY-MM-DD)
          │
          ▼
   Atomic Partition Write:
     1. Write temp file: data/lake/dt=YYYY-MM-DD/.events-<epochMs>-<seq>.tmp
     2. Atomic move -> data/lake/dt=YYYY-MM-DD/events-<epochMs>-<seq>.json
```

### Key Guarantees
- **No partial reads for DuckDB:** Writing to `.tmp` and performing an atomic rename (`StandardCopyOption.ATOMIC_MOVE` with fallback `REPLACE_EXISTING`) prevents DuckDB from ever reading a half-written JSON line.
- **Graceful shutdown (`@PreDestroy`):** On SIGTERM, the flusher drains all remaining buffered events to disk before the Spring context exits.
- **Bounded memory:** Ring capacity (`pulseledger.ingestion.buffer-capacity`, default `10000`) bounds heap usage under traffic bursts.

---

## 4. Lakehouse Partitioning Layout

```
data/
└── lake/
    ├── dt=2026-12-08/
    │   ├── events-1765152000123-1.json
    │   └── events-1765152005124-2.json
    └── dt=2026-12-09/
        ├── events-1765238400456-3.json
        └── events-1765238405457-4.json
```

- Each `.json` file is **NDJSON** (one JSON object per line) containing `event_id`, `source`, `event_type`, `value`, `timestamp`, `ingested_at`, and `attributes`.
- Directory names follow strict **Hive partitioning** (`dt=YYYY-MM-DD`), derived from the event's UTC `timestamp`.
- DuckDB scans the lakehouse directly via:
  ```sql
  SELECT *
  FROM read_json(
      'data/lake/**/*.json',
      format = 'newline_delimited',
      hive_partitioning = true,
      union_by_name = true
  )
  ```

---

## 5. OLAP & Anomaly Detection Design

### Aggregations
- **Staging (`stg_events`):** Incremental `delete+insert` model keyed by `event_id` with partition pruning (`WHERE dt >= MAX(dt)`) over Hive-partitioned `.json` or `.parquet` lakehouse files.
- **Hourly (`mart_hourly_metrics`):** Incremental `delete+insert` model grouped by `(dt, event_hour, source, event_type)` computing `event_count`, `avg_value`, `min_value`, `max_value`, `stddev_value`, `p95_value`, and `p99_value`.
- **Daily (`mart_daily_metrics`):** Grouped by `(dt, source, event_type)` computing daily totals, spread, and percentiles (`p95_value`, `p99_value`).

### Statistical Anomaly Detection (`mart_anomalies`)
For each `(source, event_type)` cohort with sample count $n \ge \text{MIN\_SAMPLES}$ (default `3`, configurable via `PULSELEDGER_MIN_SAMPLES` / `min_anomaly_samples`) and sample standard deviation $\sigma > 0$:

$$z_i = \frac{x_i - \mu_{\text{cohort}}}{\sigma_{\text{cohort}}}$$

Configurable parameters:
- `z_score_threshold` / `PULSELEDGER_Z_THRESHOLD` (default `2.5`)
- `min_anomaly_samples` / `PULSELEDGER_MIN_SAMPLES` (default `3`)
- `anomaly_window_hours` / `--window-hours` (optional rolling lookback window)

Events where $|z_i| > z_{\text{threshold}}$ are flagged with:
- `z_score`
- `baseline_mean`, `baseline_stddev`
- `severity`: `'CRITICAL'` if $|z_i| \ge 4.0$, `'WARNING'` if $|z_i| > 2.5$
- `direction`: `'SPIKE'` if $z_i > 0$, `'DROP'` if $z_i < 0$
