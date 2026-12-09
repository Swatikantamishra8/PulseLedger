-- Daily KPI summary across all event sources and metric types.
WITH raw_events AS (
    SELECT
        CAST(source AS VARCHAR) AS source,
        CAST(event_type AS VARCHAR) AS event_type,
        CAST(value AS DOUBLE) AS value,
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
ORDER BY dt DESC, source, event_type;
