# PulseLedger Roadmap

PulseLedger is structured around two independent contributor tracks—**`[Track: Java]`** and **`[Track: Data Analytics]`**—so backend systems engineers and data/analytics engineers can collaborate in parallel through the shared lakehouse contract (`data/lake/dt=YYYY-MM-DD/`).

---

## Tier 1 — Good First Issues (KWoC / Onboarding)

1. **`[Track: Java]` Add Request Payload Size & Attribute Count Guardrails**
   - Enforce configurable limits on `attributes` map size and key/value string lengths in `EventPayload` validation to protect the bounded buffer against pathological payloads.
   - Return structured RFC 7807 `ProblemDetail` validation responses (`400 Bad Request`).

2. **`[Track: Data Analytics]` Add Rolling P95 & P99 Latency Percentile Marts in dbt**
   - Extend `analytics-olap/dbt_project/models/marts/mart_hourly_metrics.sql` with `quantile_cont(value, 0.95)` and `quantile_cont(value, 0.99)` aggregations per `(source, event_type, event_hour)`.
   - Add `dbt` schema tests verifying non-negative latency percentiles (`p99 >= p95 >= avg`).

3. **`[Track: Data Analytics]` Add Configurable Z-Score & Minimum Sample Thresholds**
   - Parameterize the anomaly window size, `Z_THRESHOLD` (default `2.5`), and minimum sample count (`MIN_SAMPLES`) in `analytics-olap` SQL scripts and `dbt_project.yml` vars to eliminate false positives on sparse streams.

---

## Tier 2 — Core Engine Enhancements (Intermediate)

4. **`[Track: Java]` Native Apache Parquet Batch Writer**
   - Implement a `ParquetLakeWriter` option alongside the NDJSON writer in `ingestion-java/` (using `parquet-avro` or `iceberg-parquet`) so batches flush directly as ZSTD-compressed `.parquet` files into `data/lake/dt=YYYY-MM-DD/`.
   - Toggle via `pulseledger.ingestion.storage-format=ndjson|parquet`.

5. **`[Track: Java]` Backpressure Policy & Dead-Letter Spillover Queue**
   - Add configurable overflow strategies (`DROP_OLDEST`, `BLOCK_WITH_TIMEOUT`, `REJECT_429`) when `BoundedRingBuffer` reaches capacity, plus an optional local dead-letter file sink for failed flushes.
   - Expose dropped/rejected event counters on `/metrics`.

6. **`[Track: Java]` Prometheus `/actuator/prometheus` Exporter & Micrometer Metrics**
   - Wire Micrometer + Prometheus registry for ingestion latency histograms, virtual thread active flush counts, batch size distributions, and buffer utilization gauges.

7. **`[Track: Data Analytics]` Incremental dbt Models with Partition Pruning**
   - Convert `stg_events` and `mart_hourly_metrics` to dbt `incremental` materializations keyed by `dt` partition so DuckDB only scans newly landed `dt=YYYY-MM-DD` directories on scheduled runs.

---

## Tier 3 — Production Scale & Ecosystem (Advanced / GSoC)

8. **`[Track: Java]` S3 / MinIO Object Storage Lakehouse Sink**
   - Abstract `PartitionedLakeWriter` behind a `LakeSink` interface and implement an async S3/MinIO sink (AWS SDK v2) writing partitioned objects to `s3://<bucket>/lake/dt=YYYY-MM-DD/`.
   - Add LocalStack/MinIO integration test profile and `docker-compose.yml` optional profile.

9. **`[Track: Data Analytics]` Webhook & Slack Alert Dispatcher for Detected Anomalies**
   - Build an idempotent alert dispatcher in `analytics-olap/` that queries `mart_anomalies`, deduplicates `(event_id, source, anomaly_bucket)`, and pushes structured alerts to Slack / generic webhooks with cooldown windows.

10. **`[Track: Data Analytics]` Seasonal Baseline & EWMA Anomaly Detector**
    - Augment static global/grouped Z-score detection with Exponentially Weighted Moving Average (EWMA) and hour-of-day seasonal baselines in DuckDB SQL (`WINDOW` frames) to handle diurnal traffic patterns cleanly.
