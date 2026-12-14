{{
    config(
        materialized='incremental',
        unique_key='event_id',
        incremental_strategy='delete+insert'
    )
}}

{% set lake_dir = env_var('PULSELEDGER_LAKE_DIR', '../../data/lake') | replace('\\', '/') %}
{% set storage_fmt = env_var('PULSELEDGER_STORAGE_FORMAT', 'ndjson') | lower %}

WITH source_events AS (
    SELECT
        CAST(event_id AS VARCHAR) AS event_id,
        CAST(source AS VARCHAR) AS source,
        CAST(event_type AS VARCHAR) AS event_type,
        CAST(value AS DOUBLE) AS value,
        CAST(timestamp AS TIMESTAMPTZ) AS event_ts,
        CAST(ingested_at AS TIMESTAMPTZ) AS ingested_ts,
        DATE_TRUNC('hour', CAST(timestamp AS TIMESTAMPTZ)) AS event_hour,
        CAST(dt AS DATE) AS dt
    {% if storage_fmt == 'parquet' %}
    FROM read_parquet(
        '{{ lake_dir }}/**/*.parquet',
        hive_partitioning = true,
        union_by_name = true
    )
    {% else %}
    FROM read_json(
        '{{ lake_dir }}/**/*.json',
        format = 'newline_delimited',
        hive_partitioning = true,
        union_by_name = true
    )
    {% endif %}
)
SELECT *
FROM source_events
{% if is_incremental() %}
WHERE dt >= (SELECT COALESCE(MAX(dt), DATE '1970-01-01') FROM {{ this }})
{% endif %}
