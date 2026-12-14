-- Hourly aggregations including P95 & P99 percentiles computed directly over partitioned NDJSON files.
WITH raw_events AS (
    SELECT
        CAST(source AS VARCHAR) AS source,
        CAST(event_type AS VARCHAR) AS event_type,
        CAST(value AS DOUBLE) AS value,
        DATE_TRUNC('hour', CAST(timestamp AS TIMESTAMPTZ)) AS event_hour,
        CAST(dt AS DATE) AS dt
    FROM read_json(
        'data/lake/**/*.json',
        format = 'newline_delimited',
        hive_partitioning = true,
        union_by_name = true
    )
)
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
ORDER BY event_hour DESC, source, event_type;
