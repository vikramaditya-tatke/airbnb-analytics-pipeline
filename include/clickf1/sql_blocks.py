"""Build ClickHouse s3() Bronze->Silver->Gold SQL statements and parameters per entity."""

from functools import cache
from pathlib import Path
import re
from typing import Any

from .constants import S3_PREFIX

_SQL_DIR = Path(__file__).resolve().parent / "sql"
_BLOCK_PATTERN = re.compile(
    r"--\s*\[([A-Z0-9_]+)\]\s*\n(.*?)(?=(?:\n--\s*\[[A-Z0-9_]+\])|\Z)",
    re.DOTALL,
)

_SILVER_BLOCKS: dict[str, str] = {
    "drivers": "DRIVERS_BRONZE_TO_SILVER",
    "telemetry": "TELEMETRY_BRONZE_TO_SILVER",
    "laps": "LAPS_BRONZE_TO_SILVER",
    "race_control": "RACE_CONTROL_BRONZE_TO_SILVER",
}

_GOLD_BLOCKS: dict[str, tuple[str, ...]] = {
    "drivers": ("DRIVERS_SILVER_TO_GOLD", "RELOAD_DRIVERS_DICT"),
    "telemetry": (
        "DROP_TELEMETRY_PARTITION",
        "DROP_LAP_AGG_PARTITION",
        "DROP_DRIVER_SESSION_AGG_PARTITION",
        "DROP_SEASON_COUNTS_PARTITION",
        "TELEMETRY_SILVER_TO_GOLD",
    ),
    "laps": ("LAPS_SILVER_TO_GOLD",),
    "race_control": ("RACE_CONTROL_SILVER_TO_GOLD",),
}


@cache
def load_named_sql_blocks(filename: str) -> dict[str, str]:
    """Parse `-- [BLOCK_NAME]` delimited SQL statements from `include/clickf1/sql/`."""
    content = (_SQL_DIR / filename).read_text(encoding="utf-8")
    blocks = {
        match.group(1).strip(): match.group(2).strip().rstrip(";")
        for match in _BLOCK_PATTERN.finditer(content)
    }
    return blocks


def silver_sql_statement(entity: str) -> str:
    """Return Bronze tar.gz -> Hive Silver Parquet SQL for one entity type."""
    blocks = load_named_sql_blocks("03_s3_bronze_to_silver.sql")
    return blocks[_SILVER_BLOCKS[entity]]


def gold_sql_statements(entity: str) -> list[str]:
    """Return Hive Silver Parquet -> ClickHouse Gold SQL statements for one entity type."""
    blocks = load_named_sql_blocks("04_silver_to_gold.sql")
    return [blocks[name] for name in _GOLD_BLOCKS[entity]]


def gold_entity_parameters(entity: str) -> dict[str, str]:
    """Return Jinja-templated Silver Parquet URL and partition keys for Gold load."""
    silver_url = (
        "{{ var.value.clickf1_s3_endpoint }}/{{ var.value.clickf1_s3_bucket }}/"
        f"{S3_PREFIX}/silver/{entity}/"
        "season={{ logical_date.year }}/month={{ '%02d' | format(logical_date.month) }}/data.parquet"
    )
    return {
        "silver_url": silver_url,
        "season": "{{ logical_date.year }}",
        "month": "{{ logical_date.month }}",
    }


def build_silver_entity_parameters(
    *,
    s3_bucket: str,
    bronze_key: str,
    manifest: dict[str, Any],
    s3_endpoint: str,
) -> dict[str, dict[str, Any]]:
    """Return non-secret ClickHouse s3() parameters keyed by entity name for Silver tasks."""
    base_url = f"{s3_endpoint.rstrip('/')}/{s3_bucket}"
    season: int = manifest["season"]
    month: int = manifest["month"]
    round_lookup: dict[str, int] = manifest["round_lookup"]

    gp_names = list(round_lookup.keys())
    gp_glob = gp_names[0] if len(gp_names) == 1 else f"{{{','.join(gp_names)}}}"
    common = {
        "bronze_url": f"{base_url}/{bronze_key.lstrip('/')}",
        "season": season,
        "gp_glob": gp_glob,
        "gp_names": gp_names,
        "gp_rounds": list(round_lookup.values()),
    }
    return {
        entity: common
        | {
            "silver_url": (
                f"{base_url}/{S3_PREFIX}/silver/{entity}/"
                f"season={season}/month={month:02d}/data.parquet"
            )
        }
        for entity in _SILVER_BLOCKS
    }
