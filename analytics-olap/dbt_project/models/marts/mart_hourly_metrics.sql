{{
    config(
        materialized='incremental',
        unique_key=['dt', 'event_hour', 'source', 'event_type'],
        incremental_strategy='delete+insert'
    )
}}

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
FROM {{ ref('stg_events') }}
{% if is_incremental() %}
WHERE dt >= (SELECT COALESCE(MAX(dt), DATE '1970-01-01') FROM {{ this }})
{% endif %}
GROUP BY dt, event_hour, source, event_type
ORDER BY event_hour DESC, source, event_type
