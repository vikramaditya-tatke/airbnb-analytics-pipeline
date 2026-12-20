-- ClickF1 Gold Tables (ClickHouse 26.11)
-- Best practices applied:
--   schema-pk-plan-before-creation, schema-pk-cardinality-order, schema-pk-prioritize-filters
--   schema-types-native-types, schema-types-minimize-bitwidth, schema-types-lowcardinality,
--   schema-types-enum, schema-types-avoid-nullable, schema-partition-low-cardinality,
--   schema-json-when-to-use, query-index-skipping-indices, insert-mutation-avoid-update

CREATE TABLE IF NOT EXISTS f1.telemetry_samples
(
    season          UInt16,
    month           UInt8,
    round_number    UInt8,
    grand_prix      LowCardinality(String),
    session_type    Enum8('FP1' = 1, 'FP2' = 2, 'FP3' = 3, 'SQ' = 4, 'S' = 5, 'Q' = 6, 'R' = 7),
    driver_code     LowCardinality(String),
    driver_number   UInt8 DEFAULT 0,
    team_name       LowCardinality(String) DEFAULT '',
    lap_number      UInt16,
    sample_time_ms  UInt32,
    distance_m      Float32 DEFAULT 0,
    speed_kmh       UInt16 DEFAULT 0,
    rpm             UInt16 DEFAULT 0,
    gear            Int8 DEFAULT 0,
    throttle_pct    UInt8 DEFAULT 0,
    brake           UInt8 DEFAULT 0,
    drs             UInt8 DEFAULT 0,
    x               Float32 DEFAULT 0,
    y               Float32 DEFAULT 0,
    z               Float32 DEFAULT 0,
    ingested_at     DateTime64(3, 'UTC') DEFAULT now64(3),
    INDEX idx_speed  speed_kmh TYPE minmax GRANULARITY 4,
    INDEX idx_driver driver_code TYPE set(64) GRANULARITY 4
)
ENGINE = MergeTree()
PARTITION BY (season, month)
ORDER BY (season, round_number, session_type, driver_code, lap_number, sample_time_ms);

CREATE TABLE IF NOT EXISTS f1.laps
(
    season          UInt16,
    round_number    UInt8,
    grand_prix      LowCardinality(String),
    session_type    Enum8('FP1' = 1, 'FP2' = 2, 'FP3' = 3, 'SQ' = 4, 'S' = 5, 'Q' = 6, 'R' = 7),
    driver_code     LowCardinality(String),
    driver_number   UInt8 DEFAULT 0,
    team_name       LowCardinality(String) DEFAULT '',
    lap_number      UInt16,
    lap_time_ms     UInt32 DEFAULT 0,
    sector1_ms      UInt32 DEFAULT 0,
    sector2_ms      UInt32 DEFAULT 0,
    sector3_ms      UInt32 DEFAULT 0,
    speed_i1        UInt16 DEFAULT 0,
    speed_i2        UInt16 DEFAULT 0,
    speed_fl        UInt16 DEFAULT 0,
    speed_st        UInt16 DEFAULT 0,
    compound        Enum8('UNKNOWN' = 0, 'SOFT' = 1, 'MEDIUM' = 2, 'HARD' = 3, 'INTERMEDIATE' = 4, 'WET' = 5) DEFAULT 'UNKNOWN',
    tyre_life       UInt8 DEFAULT 0,
    stint           UInt8 DEFAULT 0,
    position        UInt8 DEFAULT 0,
    is_accurate     UInt8 DEFAULT 1,
    is_personal_best UInt8 DEFAULT 0,
    track_status    LowCardinality(String) DEFAULT '',
    ingested_at     DateTime64(3, 'UTC') DEFAULT now64(3),
    INDEX idx_compound compound TYPE set(16) GRANULARITY 4,
    INDEX idx_lap_time lap_time_ms TYPE minmax GRANULARITY 4
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY season
ORDER BY (season, round_number, session_type, driver_code, lap_number);

CREATE TABLE IF NOT EXISTS f1.race_control_events
(
    season          UInt16,
    round_number    UInt8,
    grand_prix      LowCardinality(String),
    session_type    Enum8('FP1' = 1, 'FP2' = 2, 'FP3' = 3, 'SQ' = 4, 'S' = 5, 'Q' = 6, 'R' = 7),
    event_time      DateTime64(3, 'UTC'),
    event_hash      UInt64,
    payload         JSON(
                        category LowCardinality(String),
                        flag LowCardinality(String),
                        scope LowCardinality(String),
                        message String
                    ),
    ingested_at     DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY season
ORDER BY (season, round_number, session_type, event_time, event_hash);

CREATE TABLE IF NOT EXISTS f1.historical_events
(
    season          UInt16,
    round_number    UInt8,
    event_name      String,
    event_slug      LowCardinality(String),
    country         LowCardinality(String) DEFAULT '',
    circuit_name    LowCardinality(String) DEFAULT '',
    event_date      Date DEFAULT toDate('1950-01-01'),
    ingested_at     DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(ingested_at)
ORDER BY (season, round_number, event_slug);

CREATE TABLE IF NOT EXISTS f1.ingestion_runs
(
    run_id          UUID DEFAULT generateUUIDv4(),
    season          UInt16,
    round_number    UInt8 DEFAULT 0,
    session_type    LowCardinality(String) DEFAULT '',
    stage           Enum8('bronze_jsonl' = 1, 'silver_parquet' = 2, 'gold_merge' = 3, 'url_stats' = 4),
    rows_affected   UInt64 DEFAULT 0,
    s3_uri          String DEFAULT '',
    ingested_at     DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree()
ORDER BY (ingested_at, run_id);


CREATE TABLE IF NOT EXISTS f1.drivers (
    season UInt16,
    grand_prix LowCardinality(String),
    session_type LowCardinality(String),
    driver_code LowCardinality(String),
    driver_number UInt8,
    team_name LowCardinality(String)
)
ENGINE = ReplacingMergeTree()
PARTITION BY season
ORDER BY (season, grand_prix, session_type, driver_code);

CREATE DICTIONARY IF NOT EXISTS f1.drivers_dict (
    season UInt16,
    grand_prix String,
    session_type String,
    driver_code String,
    driver_number UInt8 DEFAULT 0,
    team_name String DEFAULT ''
)
PRIMARY KEY season, grand_prix, session_type, driver_code
SOURCE(CLICKHOUSE(DB 'f1' TABLE 'drivers' USER 'clickhouse' PASSWORD 'clickhouse'))
LAYOUT(COMPLEX_KEY_HASHED())
LIFETIME(MIN 300 MAX 600);
