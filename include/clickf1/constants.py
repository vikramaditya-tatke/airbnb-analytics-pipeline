"""Centralized constants and SQL statements for ClickF1."""

import re

STREAM_NAMES: tuple[str, ...] = ("telemetry", "laps", "race_control")

ARCHIVE_TIMEOUT_SECONDS = 600
DRIVER_META_TIMEOUT_SECONDS = 10.0

ARCHIVE_URL_TEMPLATE = "https://codeload.github.com/TracingInsights/{season}/tar.gz/refs/heads/main"
GITHUB_TREE_URL_TEMPLATE = (
    "https://api.github.com/repos/TracingInsights/{season}/git/trees/{ref}"
)
STATS_URL_TEMPLATE = (
    "https://raw.githubusercontent.com/TracingInsights-Archive/Stats/main/{season}/events.json"
)

SESSION_NAME_MAP: dict[str, str] = {
    "Practice 1": "FP1",
    "Practice 2": "FP2",
    "Practice 3": "FP3",
    "Sprint Qualifying": "SQ",
    "Sprint Shootout": "SQ",
    "Sprint": "S",
    "Qualifying": "Q",
    "Race": "R",
    "FP1": "FP1",
    "FP2": "FP2",
    "FP3": "FP3",
    "SQ": "SQ",
    "S": "S",
    "Q": "Q",
    "R": "R",
}

ENTITY_PATTERNS: dict[str, re.Pattern[str]] = {
    "drivers": re.compile(r"^[^/]+/(?P<session>[^/]+)/drivers\.json$"),
    "race_control": re.compile(r"^[^/]+/(?P<session>[^/]+)/rcm\.json$"),
    "laps": re.compile(r"^[^/]+/(?P<session>[^/]+)/[A-Za-z]{1,4}/laptimes\.json$"),
    "telemetry": re.compile(r"^[^/]+/(?P<session>[^/]+)/[A-Za-z]{1,4}/\d+_tel\.json$"),
}

STREAM_SQL_BLOCKS: tuple[tuple[str, str, str], ...] = (
    ("telemetry", "TELEMETRY_BRONZE_TO_SILVER", "TELEMETRY_SILVER_TO_GOLD"),
    ("laps", "LAPS_BRONZE_TO_SILVER", "LAPS_SILVER_TO_GOLD"),
    ("race_control", "RACE_CONTROL_BRONZE_TO_SILVER", "RACE_CONTROL_SILVER_TO_GOLD"),
)

GOLD_TABLES: dict[str, str] = {
    "drivers": "drivers",
    "telemetry": "telemetry_samples",
    "laps": "laps",
    "race_control": "race_control_events",
}

AWS_CONN_ID = "aws_default"
S3_PREFIX = "clickf1"
CLICKHOUSE_CONN_ID = "clickhouse_default"
CLICKHOUSE_DATABASE = "f1"

QUERY_LOG_SQL = """
SELECT
    query_id,
    query_duration_ms,
    read_rows,
    read_bytes,
    written_rows,
    written_bytes,
    memory_usage
FROM system.query_log
WHERE query_id IN {query_ids:Array(String)}
  AND type = 'QueryFinish'
"""
