-- ClickHouse 26.11 Pure-SQL ELT: Hive-Partitioned Silver Parquet -> Gold MergeTree & MVs
-- Per clickhouse-best-practices (query-join-consider-alternatives), enriches driver_number and
-- team_name via in-memory dictGetOrDefault('f1.drivers_dict', ...) instead of Silver/query JOINs.

-- [DRIVERS_SILVER_TO_GOLD]
INSERT INTO f1.drivers (
    season, grand_prix, session_type, driver_code, driver_number, team_name
)
SELECT
    season, grand_prix, session_type, driver_code, driver_number, team_name
FROM s3({silver_url:String}, {ak:String}, {sk:String}, {st:String}, 'Parquet')
SETTINGS
    use_hive_partitioning = 1,
    enable_reads_from_columns_cache = 1;

-- [RELOAD_DRIVERS_DICT]
SYSTEM RELOAD DICTIONARY f1.drivers_dict;

-- [DROP_TELEMETRY_PARTITION]
ALTER TABLE f1.telemetry_samples DROP PARTITION ({season:UInt16}, {month:UInt8});

-- [DROP_LAP_AGG_PARTITION]
ALTER TABLE f1.telemetry_lap_agg DROP PARTITION ({season:UInt16}, {month:UInt8});

-- [DROP_DRIVER_SESSION_AGG_PARTITION]
ALTER TABLE f1.telemetry_driver_session_agg DROP PARTITION ({season:UInt16}, {month:UInt8});

-- [DROP_SEASON_COUNTS_PARTITION]
ALTER TABLE f1.season_telemetry_counts DROP PARTITION ({season:UInt16}, {month:UInt8});

-- [TELEMETRY_SILVER_TO_GOLD]
INSERT INTO f1.telemetry_samples (
    season, month, round_number, grand_prix, session_type,
    driver_code, driver_number, team_name, lap_number, sample_time_ms,
    distance_m, speed_kmh, rpm, gear, throttle_pct, brake, drs, x, y, z
)
SELECT
    season,
    toUInt8({month:UInt8}) AS month,
    round_number,
    grand_prix,
    CAST(session_type AS Enum8('FP1' = 1, 'FP2' = 2, 'FP3' = 3, 'SQ' = 4, 'S' = 5, 'Q' = 6, 'R' = 7)),
    driver_code,
    dictGetOrDefault('f1.drivers_dict', 'driver_number', (season, grand_prix, session_type, driver_code), toUInt8(0)),
    dictGetOrDefault('f1.drivers_dict', 'team_name', (season, grand_prix, session_type, driver_code), ''),
    lap_number,
    sample_time_ms,
    distance_m,
    speed_kmh,
    rpm,
    gear,
    throttle_pct,
    brake,
    drs,
    x,
    y,
    z
FROM s3({silver_url:String}, {ak:String}, {sk:String}, {st:String}, 'Parquet')
SETTINGS
    use_hive_partitioning = 1,
    input_format_parquet_enable_row_group_prefetch = 1,
    enable_reads_from_columns_cache = 1,
    max_insert_threads = 4,
    max_execution_time = 1800;

-- [LAPS_SILVER_TO_GOLD]
INSERT INTO f1.laps (
    season, round_number, grand_prix, session_type,
    driver_code, driver_number, team_name, lap_number,
    lap_time_ms, sector1_ms, sector2_ms, sector3_ms,
    speed_i1, speed_i2, speed_fl, speed_st,
    compound, tyre_life, stint, position,
    is_accurate, is_personal_best, track_status
)
SELECT
    season,
    round_number,
    grand_prix,
    CAST(session_type AS Enum8('FP1' = 1, 'FP2' = 2, 'FP3' = 3, 'SQ' = 4, 'S' = 5, 'Q' = 6, 'R' = 7)),
    driver_code,
    if(
        driver_number > 0,
        driver_number,
        dictGetOrDefault('f1.drivers_dict', 'driver_number', (season, grand_prix, session_type, driver_code), toUInt8(0))
    ),
    if(
        length(team_name) > 0,
        team_name,
        dictGetOrDefault('f1.drivers_dict', 'team_name', (season, grand_prix, session_type, driver_code), '')
    ),
    lap_number,
    lap_time_ms,
    sector1_ms,
    sector2_ms,
    sector3_ms,
    speed_i1,
    speed_i2,
    speed_fl,
    speed_st,
    CAST(
        multiIf(
            upper(compound) IN ('SOFT', 'MEDIUM', 'HARD', 'INTERMEDIATE', 'WET'),
            upper(compound),
            'UNKNOWN'
        ) AS Enum8('UNKNOWN' = 0, 'SOFT' = 1, 'MEDIUM' = 2, 'HARD' = 3, 'INTERMEDIATE' = 4, 'WET' = 5)
    ),
    tyre_life,
    stint,
    position,
    is_accurate,
    is_personal_best,
    track_status
FROM s3({silver_url:String}, {ak:String}, {sk:String}, {st:String}, 'Parquet')
SETTINGS
    use_hive_partitioning = 1,
    enable_reads_from_columns_cache = 1;

-- [RACE_CONTROL_SILVER_TO_GOLD]
INSERT INTO f1.race_control_events (
    season, round_number, grand_prix, session_type,
    event_time, event_hash, payload
)
SELECT
    season,
    round_number,
    grand_prix,
    CAST(session_type AS Enum8('FP1' = 1, 'FP2' = 2, 'FP3' = 3, 'SQ' = 4, 'S' = 5, 'Q' = 6, 'R' = 7)),
    fromUnixTimestamp64Milli(event_time_ms, 'UTC'),
    event_hash,
    CAST(payload_json AS JSON(
        category LowCardinality(String),
        flag LowCardinality(String),
        scope LowCardinality(String),
        message String
    ))
FROM s3({silver_url:String}, {ak:String}, {sk:String}, {st:String}, 'Parquet')
SETTINGS
    use_hive_partitioning = 1,
    enable_reads_from_columns_cache = 1;
