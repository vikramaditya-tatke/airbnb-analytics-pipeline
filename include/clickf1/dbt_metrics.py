"""Cosmos callback correlating dbt run_results.json query_ids with ClickHouse system.query_log."""

from pathlib import Path
from typing import Any

import orjson
import structlog
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook

from .constants import CLICKHOUSE_CONN_ID, QUERY_LOG_SQL

_log = structlog.get_logger(component="clickf1.dbt_metrics")


def log_dbt_clickhouse_metrics(project_dir: str, **kwargs: Any) -> list[dict[str, Any]]:
    """Log per-model dbt execution metrics enriched from ClickHouse system.query_log."""
    run_results_path = Path(project_dir) / "target" / "run_results.json"
    results: list[dict[str, Any]] = orjson.loads(run_results_path.read_bytes())["results"]
    query_ids = [
        query_id
        for result in results
        if (query_id := result["adapter_response"].get("query_id"))
    ]

    stats: dict[str, dict[str, int]] = {}
    if query_ids:
        with ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID).get_client() as client:
            client.command("SYSTEM FLUSH LOGS")
            rows = client.query(QUERY_LOG_SQL, parameters={"query_ids": query_ids}).result_rows
        stats = {
            str(query_id): {
                "query_duration_ms": int(duration_ms),
                "read_rows": int(read_rows),
                "read_bytes": int(read_bytes),
                "written_rows": int(written_rows),
                "written_bytes": int(written_bytes),
                "memory_usage_bytes": int(memory_usage),
            }
            for query_id, duration_ms, read_rows, read_bytes, written_rows, written_bytes, memory_usage in rows
        }

    records = [
        {
            "unique_id": result["unique_id"],
            "status": result["status"],
            "execution_time_s": round(float(result["execution_time"]), 4),
            "failures": result["failures"],
            "query_id": (query_id := result["adapter_response"].get("query_id")),
            **(stats.get(query_id, {}) if query_id else {}),
        }
        for result in results
    ]
    for record in records:
        _log.info("dbt.node_metrics", **record)
    return records
