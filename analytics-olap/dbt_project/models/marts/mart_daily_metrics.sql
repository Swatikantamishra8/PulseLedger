{{ config(materialized='table') }}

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
FROM {{ ref('stg_events') }}
GROUP BY dt, source, event_type
ORDER BY dt DESC, source, event_type
