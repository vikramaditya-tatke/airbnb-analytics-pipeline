{{
    config(
        materialized='materialized_view',
        engine='SummingMergeTree()',
        partition_by='(season, month)',
        order_by='(season, driver_code)',
        tags=['clickhouse_mv'],
    )
}}

-- Incremental MV (insert trigger) feeding f1.season_telemetry_counts from f1.telemetry_samples.
-- Deploy-only: excluded from the monthly Airflow Cosmos run via --exclude tag:clickhouse_mv.
SELECT
    season,
    month,
    driver_code,
    count() AS sample_count
FROM {{ source('f1', 'telemetry_samples') }}
GROUP BY
    season,
    month,
    driver_code
