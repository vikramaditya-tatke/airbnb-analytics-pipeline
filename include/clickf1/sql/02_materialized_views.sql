-- ClickF1 Incremental Materialized Views (ClickHouse 26.11)
-- Canonical dbt-clickhouse models live in include/clickf1_dbt/models/materialized_views/
-- (tagged `clickhouse_mv`, excluded from the monthly Airflow Cosmos run).
-- This file is kept as standalone bootstrap DDL for fresh bare-metal init.
-- Insert triggers with explicit target tables (zero .inner_id.* hidden tables).
-- Partitioned by (season, month) to match f1.telemetry_samples for instant DROP PARTITION idempotency.
-- Post-load Gold marts (driver_career_leaderboard, circuit_lap_records) are owned by dbt.

-- 1. Incremental MV: Per-lap telemetry rollup (AggregatingMergeTree)
CREATE TABLE IF NOT EXISTS f1.telemetry_lap_agg
(
    season          UInt16,
    month           UInt8,
    round_number    UInt8,
    grand_prix      SimpleAggregateFunction(anyLast, LowCardinality(String)),
    session_type    Enum8('FP1' = 1, 'FP2' = 2, 'FP3' = 3, 'SQ' = 4, 'S' = 5, 'Q' = 6, 'R' = 7),
    driver_code     LowCardinality(String),
    team_name       SimpleAggregateFunction(anyLast, LowCardinality(String)),
    lap_number      UInt16,
    sample_count    AggregateFunction(count, UInt64),
    max_speed_kmh   AggregateFunction(max, UInt16),
    avg_speed_kmh   AggregateFunction(avg, UInt16),
    avg_throttle    AggregateFunction(avg, UInt8),
    p95_speed_kmh   AggregateFunction(quantile(0.95), UInt16),
    drs_active_cnt  AggregateFunction(sum, UInt64)
)
ENGINE = AggregatingMergeTree()
PARTITION BY (season, month)
ORDER BY (season, round_number, session_type, driver_code, lap_number);

CREATE MATERIALIZED VIEW IF NOT EXISTS f1.telemetry_lap_agg_mv
TO f1.telemetry_lap_agg
AS SELECT
    season,
    month,
    round_number,
    grand_prix,
    session_type,
    driver_code,
    team_name,
    lap_number,
    countState(toUInt64(1))         AS sample_count,
    maxState(speed_kmh)             AS max_speed_kmh,
    avgState(speed_kmh)             AS avg_speed_kmh,
    avgState(throttle_pct)          AS avg_throttle,
    quantileState(0.95)(speed_kmh)  AS p95_speed_kmh,
    sumState(toUInt64(drs > 0))     AS drs_active_cnt
FROM f1.telemetry_samples
GROUP BY season, month, round_number, grand_prix, session_type, driver_code, team_name, lap_number;

-- 2. Incremental MV: Driver x Session rollup (AggregatingMergeTree)
CREATE TABLE IF NOT EXISTS f1.telemetry_driver_session_agg
(
    season          UInt16,
    month           UInt8,
    round_number    UInt8,
    grand_prix      SimpleAggregateFunction(anyLast, LowCardinality(String)),
    session_type    Enum8('FP1' = 1, 'FP2' = 2, 'FP3' = 3, 'SQ' = 4, 'S' = 5, 'Q' = 6, 'R' = 7),
    driver_code     LowCardinality(String),
    team_name       SimpleAggregateFunction(anyLast, LowCardinality(String)),
    sample_count    AggregateFunction(count, UInt64),
    max_speed_kmh   AggregateFunction(max, UInt16),
    avg_speed_kmh   AggregateFunction(avg, UInt16),
    max_lap         AggregateFunction(max, UInt16)
)
ENGINE = AggregatingMergeTree()
PARTITION BY (season, month)
ORDER BY (season, round_number, session_type, driver_code);

CREATE MATERIALIZED VIEW IF NOT EXISTS f1.telemetry_driver_session_agg_mv
TO f1.telemetry_driver_session_agg
AS SELECT
    season,
    month,
    round_number,
    grand_prix,
    session_type,
    driver_code,
    team_name,
    countState(toUInt64(1)) AS sample_count,
    maxState(speed_kmh)     AS max_speed_kmh,
    avgState(speed_kmh)     AS avg_speed_kmh,
    maxState(lap_number)    AS max_lap
FROM f1.telemetry_samples
GROUP BY season, month, round_number, grand_prix, session_type, driver_code, team_name;

-- 3. Incremental MV: Season x Driver sample counter (SummingMergeTree)
CREATE TABLE IF NOT EXISTS f1.season_telemetry_counts
(
    season          UInt16,
    month           UInt8,
    driver_code     LowCardinality(String),
    sample_count    UInt64
)
ENGINE = SummingMergeTree()
PARTITION BY (season, month)
ORDER BY (season, driver_code);

CREATE MATERIALIZED VIEW IF NOT EXISTS f1.season_telemetry_counts_mv
TO f1.season_telemetry_counts
AS SELECT
    season,
    month,
    driver_code,
    count() AS sample_count
FROM f1.telemetry_samples
GROUP BY season, month, driver_code;
