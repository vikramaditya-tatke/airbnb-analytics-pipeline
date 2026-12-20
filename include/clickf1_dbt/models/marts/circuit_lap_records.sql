{{ config(order_by='(grand_prix, season, fastest_lap_ms)') }}

SELECT
    grand_prix,
    season,
    session_type,
    argMin(driver_code, lap_time_ms) AS fastest_driver,
    argMin(team_name, lap_time_ms) AS fastest_team,
    argMin(compound, lap_time_ms) AS compound,
    min(lap_time_ms) AS fastest_lap_ms,
    count() AS accurate_laps
FROM {{ ref('stg_laps') }}
WHERE lap_time_ms > 0 AND is_accurate = 1
GROUP BY
    grand_prix,
    season,
    session_type
