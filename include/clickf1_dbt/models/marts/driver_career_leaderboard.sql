{{ config(order_by='(season, driver_code)') }}

WITH
    lap_stats AS (
        SELECT
            season,
            driver_code,
            any(team_name) AS team_name,
            count() AS total_laps,
            minIf(lap_time_ms, lap_time_ms > 0 AND is_accurate = 1) AS best_lap_ms,
            countDistinct(round_number) AS rounds_entered
        FROM {{ ref('stg_laps') }}
        GROUP BY season, driver_code
    ),
    session_telemetry AS (
        SELECT
            season,
            round_number,
            session_type,
            driver_code,
            countMerge(sample_count) AS session_samples,
            maxMerge(max_speed_kmh) AS session_peak_speed,
            avgMerge(avg_speed_kmh) AS session_avg_speed
        FROM {{ source('f1', 'telemetry_driver_session_agg') }}
        GROUP BY season, round_number, session_type, driver_code
    ),
    telemetry_stats AS (
        SELECT
            season,
            driver_code,
            toUInt64(sum(session_samples)) AS total_samples,
            maxIf(session_peak_speed, session_peak_speed <= 400) AS peak_speed_kmh,
            round(avg(session_avg_speed), 1) AS avg_speed_kmh
        FROM session_telemetry
        GROUP BY season, driver_code
    )
SELECT
    telemetry.season AS season,
    telemetry.driver_code AS driver_code,
    coalesce(nullIf(laps.team_name, ''), telemetry.driver_code) AS team_name,
    telemetry.total_samples AS total_samples,
    telemetry.peak_speed_kmh AS peak_speed_kmh,
    telemetry.avg_speed_kmh AS avg_speed_kmh,
    toUInt64(coalesce(laps.total_laps, 0)) AS total_laps,
    toUInt32(coalesce(laps.best_lap_ms, 0)) AS best_lap_ms,
    toUInt32(coalesce(laps.rounds_entered, 0)) AS rounds_entered
FROM telemetry_stats AS telemetry
LEFT JOIN lap_stats AS laps
    ON telemetry.season = laps.season AND telemetry.driver_code = laps.driver_code
