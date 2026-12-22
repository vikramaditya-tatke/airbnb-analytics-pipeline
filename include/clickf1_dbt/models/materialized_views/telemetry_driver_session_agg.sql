{{
    config(
        materialized='materialized_view',
        engine='AggregatingMergeTree()',
        partition_by='(season, month)',
        order_by='(season, round_number, session_type, driver_code)',
        tags=['clickhouse_mv'],
    )
}}

-- Incremental MV (insert trigger) feeding f1.telemetry_driver_session_agg from f1.telemetry_samples.
-- Deploy-only: excluded from the monthly Airflow Cosmos run via --exclude tag:clickhouse_mv.
SELECT
    season,
    month,
    round_number,
    grand_prix,
    session_type,
    driver_code,
    team_name,
    countState(toUInt64(1)) AS sample_count,
    maxState(speed_kmh) AS max_speed_kmh,
    avgState(speed_kmh) AS avg_speed_kmh,
    maxState(lap_number) AS max_lap
FROM {{ source('f1', 'telemetry_samples') }}
GROUP BY
    season,
    month,
    round_number,
    grand_prix,
    session_type,
    driver_code,
    team_name
