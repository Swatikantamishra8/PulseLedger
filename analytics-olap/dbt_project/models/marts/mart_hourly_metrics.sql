{{ config(materialized='table') }}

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
    ROUND(QUANTILE_CONT(value, 0.95), 4) AS p95_value
FROM {{ ref('stg_events') }}
GROUP BY dt, event_hour, source, event_type
ORDER BY event_hour DESC, source, event_type
