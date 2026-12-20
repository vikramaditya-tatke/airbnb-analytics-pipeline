-- Latest deduplicated lap per (season, round, grand_prix, session, driver, lap)
-- Uses argMax(..., ingested_at) instead of FINAL per ClickHouse ReplacingMergeTree best practices.
SELECT
    season,
    round_number,
    grand_prix,
    session_type,
    driver_code,
    lap_number,
    argMax(team_name, ingested_at) AS team_name,
    argMax(lap_time_ms, ingested_at) AS lap_time_ms,
    argMax(compound, ingested_at) AS compound,
    argMax(is_accurate, ingested_at) AS is_accurate
FROM {{ source('f1', 'laps') }}
GROUP BY
    season,
    round_number,
    grand_prix,
    session_type,
    driver_code,
    lap_number
