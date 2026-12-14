-- Singular dbt test verifying quantile ordering in mart_hourly_metrics.
SELECT *
FROM {{ ref('mart_hourly_metrics') }}
WHERE p99_value < p95_value
   OR p95_value < min_value
   OR p99_value > max_value
