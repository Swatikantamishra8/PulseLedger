{{ config(materialized='table') }}

{% set z_thresh = env_var('PULSELEDGER_Z_THRESHOLD', var('z_score_threshold')) | float %}
{% set min_samples = env_var('PULSELEDGER_MIN_SAMPLES', var('min_anomaly_samples')) | int %}
{% set window_hours = var('anomaly_window_hours', none) %}

WITH windowed_events AS (
    SELECT *
    FROM {{ ref('stg_events') }}
    {% if window_hours is not none %}
    WHERE event_ts >= (SELECT MAX(event_ts) - INTERVAL '{{ window_hours | int }} hours' FROM {{ ref('stg_events') }})
    {% endif %}
),
cohort_stats AS (
    SELECT
        source,
        event_type,
        COUNT(*) AS sample_count,
        AVG(value) AS baseline_mean,
        STDDEV_SAMP(value) AS baseline_stddev
    FROM windowed_events
    GROUP BY source, event_type
),
scored AS (
    SELECT
        e.event_id,
        e.dt,
        e.event_ts,
        e.source,
        e.event_type,
        e.value,
        ROUND(c.baseline_mean, 4) AS baseline_mean,
        ROUND(c.baseline_stddev, 4) AS baseline_stddev,
        ROUND((e.value - c.baseline_mean) / c.baseline_stddev, 4) AS z_score
    FROM windowed_events e
    JOIN cohort_stats c
      ON e.source = c.source
     AND e.event_type = c.event_type
    WHERE c.sample_count >= {{ min_samples }}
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
WHERE ABS(z_score) > {{ z_thresh }}
ORDER BY ABS(z_score) DESC, event_ts DESC
