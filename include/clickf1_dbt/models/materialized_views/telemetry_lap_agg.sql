{{
    config(
        materialized='materialized_view',
        engine='AggregatingMergeTree()',
        partition_by='(season, month)',
        order_by='(season, round_number, session_type, driver_code, lap_number)',
        tags=['clickhouse_mv'],
    )
}}

-- Incremental MV (insert trigger) feeding f1.telemetry_lap_agg from f1.telemetry_samples.
-- Deploy-only: excluded from the monthly Airflow Cosmos run via --exclude tag:clickhouse_mv.
SELECT
    season,
    month,
    round_number,
    grand_prix,
    session_type,
    driver_code,
    team_name,
    lap_number,
    countState(toUInt64(1)) AS sample_count,
    maxState(speed_kmh) AS max_speed_kmh,
    avgState(speed_kmh) AS avg_speed_kmh,
    avgState(throttle_pct) AS avg_throttle,
    quantileState(0.95)(speed_kmh) AS p95_speed_kmh,
    sumState(toUInt64(drs > 0)) AS drs_active_cnt
FROM {{ source('f1', 'telemetry_samples') }}
GROUP BY
    season,
    month,
    round_number,
    grand_prix,
    session_type,
    driver_code,
    team_name,
    lap_number
