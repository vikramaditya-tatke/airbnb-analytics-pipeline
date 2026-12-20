"""Build ClickHouse s3() Bronze->Silver->Gold SQL statements and parameters per entity."""

import re
from pathlib import Path
from typing import Any

from .constants import S3_PREFIX, STREAM_SQL_BLOCKS

_SQL_DIR = Path(__file__).resolve().parent / "sql"
_BLOCK_PATTERN = re.compile(
    r"--\s*\[([A-Z0-9_]+)\]\s*\n(.*?)(?=(?:\n--\s*\[[A-Z0-9_]+\])|\Z)", re.DOTALL
)
_ENTITY_BLOCK_MAP = {entity: (bronze, silver) for entity, bronze, silver in STREAM_SQL_BLOCKS}


def load_named_sql_blocks(path: Path) -> dict[str, str]:
    """Parse `-- [BLOCK_NAME]` delimited SQL statements."""
    content = path.read_text(encoding="utf-8")
    blocks = {
        match.group(1).strip(): match.group(2).strip().rstrip(";")
        for match in _BLOCK_PATTERN.finditer(content)
    }
    return blocks


def silver_sql_statement(entity: str) -> str:
    """Return Bronze tar.gz -> Hive Silver Parquet SQL for one entity type."""
    bronze_to_silver = load_named_sql_blocks(_SQL_DIR / "03_s3_bronze_to_silver.sql")
    block_name = "DRIVERS_BRONZE_TO_SILVER" if entity == "drivers" else _ENTITY_BLOCK_MAP[entity][0]
    statement = bronze_to_silver[block_name]
    return statement


def gold_sql_statements(entity: str) -> list[str]:
    """Return Hive Silver Parquet -> ClickHouse Gold SQL statements for one entity type."""
    silver_to_gold = load_named_sql_blocks(_SQL_DIR / "04_silver_to_gold.sql")
    if entity == "drivers":
        statements = [
            silver_to_gold["DRIVERS_SILVER_TO_GOLD"],
            silver_to_gold["RELOAD_DRIVERS_DICT"],
        ]
        return statements
    if entity == "telemetry":
        statements = [
            silver_to_gold["DROP_TELEMETRY_PARTITION"],
            silver_to_gold["DROP_LAP_AGG_PARTITION"],
            silver_to_gold["DROP_DRIVER_SESSION_AGG_PARTITION"],
            silver_to_gold["DROP_SEASON_COUNTS_PARTITION"],
            silver_to_gold["TELEMETRY_SILVER_TO_GOLD"],
        ]
        return statements
    block_name = _ENTITY_BLOCK_MAP[entity][1]
    statements = [silver_to_gold[block_name]]
    return statements


def gold_entity_parameters(entity: str) -> dict[str, str]:
    """Return Jinja-templated Silver Parquet URL and partition keys for Gold load."""
    silver_url = (
        f"https://{{{{ var.value.clickf1_s3_bucket }}}}.s3.amazonaws.com/"
        f"{S3_PREFIX}/silver/{entity}/"
        "season={{ logical_date.year }}/month={{ '%02d' | format(logical_date.month) }}/data.parquet"
    )
    parameters = {
        "silver_url": silver_url,
        "season": "{{ logical_date.year }}",
        "month": "{{ logical_date.month }}",
    }
    return parameters


def build_silver_entity_parameters(
    *,
    s3_bucket: str,
    bronze_key: str,
    manifest: dict[str, Any],
) -> dict[str, dict[str, Any]]:
    """Return non-secret ClickHouse s3() parameters keyed by entity name for Silver tasks."""
    s3_base_url = f"https://{s3_bucket}.s3.amazonaws.com"
    season: int = manifest["season"]
    month: int = manifest["month"]
    round_lookup: dict[str, int] = manifest["round_lookup"]

    common = {
        "bronze_url": f"{s3_base_url}/{bronze_key.lstrip('/')}",
        "season": season,
        "gp_names": list(round_lookup.keys()),
        "gp_rounds": list(round_lookup.values()),
    }
    entity_names = ("drivers", *_ENTITY_BLOCK_MAP.keys())
    all_params = {
        entity: common
        | {
            "silver_url": (
                f"{s3_base_url}/{S3_PREFIX}/silver/{entity}/"
                f"season={season}/month={month:02d}/data.parquet"
            )
        }
        for entity in entity_names
    }
    return all_params
