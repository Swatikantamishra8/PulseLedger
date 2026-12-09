-- Statistical anomaly detection flagging events with |Z-score| > 2.5 per (source, event_type).
WITH raw_events AS (
    SELECT
        CAST(event_id AS VARCHAR) AS event_id,
        CAST(source AS VARCHAR) AS source,
        CAST(event_type AS VARCHAR) AS event_type,
        CAST(value AS DOUBLE) AS value,
        CAST(timestamp AS TIMESTAMPTZ) AS event_ts,
        CAST(dt AS DATE) AS dt
    FROM read_json(
        'data/lake/**/*.json',
        format = 'newline_delimited',
        hive_partitioning = true,
        union_by_name = true
    )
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
    WHERE c.sample_count >= 3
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
WHERE ABS(z_score) > 2.5
ORDER BY ABS(z_score) DESC, event_ts DESC;
