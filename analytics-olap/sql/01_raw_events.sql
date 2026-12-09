-- Direct zero-copy scan of Hive-partitioned NDJSON events in DuckDB.
-- Replace 'data/lake/**/*.json' with your lake path when invoking via CLI.
SELECT
    CAST(event_id AS VARCHAR) AS event_id,
    CAST(source AS VARCHAR) AS source,
    CAST(event_type AS VARCHAR) AS event_type,
    CAST(value AS DOUBLE) AS value,
    CAST(timestamp AS TIMESTAMPTZ) AS event_ts,
    CAST(ingested_at AS TIMESTAMPTZ) AS ingested_ts,
    DATE_TRUNC('hour', CAST(timestamp AS TIMESTAMPTZ)) AS event_hour,
    CAST(dt AS DATE) AS dt,
    attributes
FROM read_json(
    'data/lake/**/*.json',
    format = 'newline_delimited',
    hive_partitioning = true,
    union_by_name = true
);
