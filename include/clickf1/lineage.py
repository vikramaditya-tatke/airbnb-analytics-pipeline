"""OpenLineage v2 extraction and facet builders for ClickF1 tasks and ClickHouseOperator."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import re
from typing import Any
from urllib.parse import urlparse

from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from airflow.providers.common.compat.lineage.hook import get_hook_lineage_collector
from airflow.providers.openlineage.extractors import OperatorLineage
from openlineage.client.event_v2 import InputDataset, OutputDataset
from openlineage.client.facet_v2 import (
    input_statistics_input_dataset,
    output_statistics_output_dataset,
    sql_job,
)
from openlineage.common.sql import parse as parse_sql

_S3_OUTPUT_PATTERN = re.compile(
    r"INSERT\s+INTO\s+FUNCTION\s+s3\(\s*\{([A-Za-z0-9_]+)\s*:[^}]+\}",
    re.IGNORECASE,
)
_INSERT_TABLE_PATTERN = re.compile(
    r"INSERT\s+INTO\s+(?!FUNCTION\b)([A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+)?)",
    re.IGNORECASE,
)
_S3_INPUT_PATTERN = re.compile(
    r"FROM\s+s3\(\s*\{([A-Za-z0-9_]+)\s*:[^}]+\}",
    re.IGNORECASE,
)
_DICT_GET_PATTERN = re.compile(
    r"dictGet(?:OrDefault|OrNull)?\(\s*'([A-Za-z0-9_]+\.[A-Za-z0-9_]+)'",
    re.IGNORECASE,
)
_PARTITION_SEGMENT_PATTERN = re.compile(
    r"/(?:season=\d{4}(?:/month=\d{2})?(?:/[^/]+)?|season=\d{4}\.tar\.gz)$"
)
_JSONL_FILE_PATTERN = re.compile(
    r"(/bronze_json)/season=\d{4}/month=\d{2}/([A-Za-z0-9_]+)\.jsonl\.zst$"
)


@dataclass(frozen=True, slots=True)
class DatasetRef:
    """Canonical OpenLineage dataset reference (namespace + logical name)."""

    namespace: str
    name: str


@dataclass(frozen=True, slots=True)
class ClickHouseExecutionStats:
    """Aggregated runtime I/O metrics from ClickHouse X-ClickHouse-Summary headers."""

    read_rows: int
    read_bytes: int
    written_rows: int
    written_bytes: int

    @classmethod
    def from_summary(cls, summary: Mapping[str, Any] | None) -> "ClickHouseExecutionStats | None":
        if not summary:
            return None
        statements: Sequence[Mapping[str, Any]] = summary.get("statements", ())
        return cls(
            read_rows=int(summary.get("read_rows", 0)),
            read_bytes=sum(int(item.get("read_bytes", 0)) for item in statements),
            written_rows=int(summary.get("written_rows", 0)),
            written_bytes=sum(int(item.get("written_bytes", 0)) for item in statements),
        )


def normalize_object_key(key: str) -> str:
    """Collapse monthly/season partition segments to a stable logical dataset prefix."""
    cleaned = key.lstrip("/")
    jsonl_match = _JSONL_FILE_PATTERN.search(cleaned)
    if jsonl_match:
        prefix_end = jsonl_match.start()
        return f"{cleaned[:prefix_end]}{jsonl_match.group(1)}/{jsonl_match.group(2)}"
    return _PARTITION_SEGMENT_PATTERN.sub("", cleaned)


def parse_s3_url(url: str) -> DatasetRef | None:
    """Parse an S3/R2 HTTP(S) or s3:// URI into a canonical OpenLineage DatasetRef."""
    parsed = urlparse(url)
    if parsed.scheme == "s3" and parsed.netloc:
        return DatasetRef(
            namespace=f"s3://{parsed.netloc}",
            name=normalize_object_key(parsed.path),
        )
    if parsed.scheme in ("http", "https"):
        path_parts = [part for part in parsed.path.split("/") if part]
        if len(path_parts) >= 2:
            bucket, key = path_parts[0], "/".join(path_parts[1:])
            return DatasetRef(
                namespace=f"s3://{bucket}",
                name=normalize_object_key(key),
            )
    return None


def resolve_clickhouse_namespace(conn_id: str) -> str:
    """Resolve the ClickHouse OpenLineage namespace from the Airflow connection."""
    hook = ClickHouseHook(clickhouse_conn_id=conn_id)
    authority = hook.get_openlineage_authority_part(hook.get_connection(conn_id))
    return f"clickhouse://{authority}"


def parse_clickhouse_sql_lineage(
    statements: Sequence[str],
    *,
    parameters: Mapping[str, Any] | None,
    clickhouse_namespace: str,
    default_database: str | None = None,
) -> tuple[list[DatasetRef], list[DatasetRef]]:
    """Extract deduplicated input and output DatasetRefs from ClickHouse SQL + parameters."""
    params = parameters or {}
    inputs: dict[DatasetRef, None] = {}
    outputs: dict[DatasetRef, None] = {}

    for sql in statements:
        for param_name in _S3_INPUT_PATTERN.findall(sql):
            raw_url = params.get(param_name)
            if isinstance(raw_url, str) and (ref := parse_s3_url(raw_url)):
                inputs[ref] = None

        for param_name in _S3_OUTPUT_PATTERN.findall(sql):
            raw_url = params.get(param_name)
            if isinstance(raw_url, str) and (ref := parse_s3_url(raw_url)):
                outputs[ref] = None

        for dict_name in _DICT_GET_PATTERN.findall(sql):
            inputs[DatasetRef(namespace=clickhouse_namespace, name=dict_name)] = None

        for target_table in _INSERT_TABLE_PATTERN.findall(sql):
            qualified = _qualify_table(target_table, default_database)
            if qualified:
                outputs[DatasetRef(namespace=clickhouse_namespace, name=qualified)] = None

        sql_meta = parse_sql([sql], dialect="clickhouse")
        if sql_meta is None:
            continue

        for table in sql_meta.in_tables:
            if table.name.lower() == "s3":
                continue
            qualified = _qualify_table(table.qualified_name, default_database)
            if qualified:
                inputs[DatasetRef(namespace=clickhouse_namespace, name=qualified)] = None

        for table in sql_meta.out_tables:
            if table.name.lower() == "s3":
                continue
            qualified = _qualify_table(table.qualified_name, default_database)
            if qualified:
                outputs[DatasetRef(namespace=clickhouse_namespace, name=qualified)] = None

    return list(inputs), list(outputs)


def build_clickhouse_operator_lineage(
    *,
    statements: Sequence[str],
    parameters: Mapping[str, Any] | None,
    conn_id: str,
    database: str | None = None,
    execution_summary: Mapping[str, Any] | None = None,
) -> OperatorLineage:
    """Build OpenLineage OperatorLineage with SQLJobFacet and runtime I/O statistics."""
    namespace = resolve_clickhouse_namespace(conn_id)
    input_refs, output_refs = parse_clickhouse_sql_lineage(
        statements,
        parameters=parameters,
        clickhouse_namespace=namespace,
        default_database=database,
    )
    stats = ClickHouseExecutionStats.from_summary(execution_summary)

    input_facets: dict[str, Any] = {}
    output_facets: dict[str, Any] = {}
    if stats is not None:
        if stats.read_rows > 0 or stats.read_bytes > 0:
            input_facets["inputStatistics"] = (
                input_statistics_input_dataset.InputStatisticsInputDatasetFacet(
                    rowCount=stats.read_rows,
                    size=stats.read_bytes,
                )
            )
        if stats.written_rows > 0 or stats.written_bytes > 0:
            output_facets["outputStatistics"] = (
                output_statistics_output_dataset.OutputStatisticsOutputDatasetFacet(
                    rowCount=stats.written_rows,
                    size=stats.written_bytes,
                )
            )

    inputs = [
        InputDataset(namespace=ref.namespace, name=ref.name, inputFacets=dict(input_facets))
        for ref in input_refs
    ]
    outputs = [
        OutputDataset(namespace=ref.namespace, name=ref.name, outputFacets=dict(output_facets))
        for ref in output_refs
    ]
    query_text = ";\n\n".join(stmt.strip().rstrip(";") for stmt in statements if stmt.strip())
    job_facets: dict[str, Any] = (
        {"sql": sql_job.SQLJobFacet(query=query_text)} if query_text else {}
    )
    return OperatorLineage(inputs=inputs, outputs=outputs, job_facets=job_facets)


def record_s3_task_lineage(
    context: Any,
    *,
    bucket: str,
    input_keys: Sequence[str] = (),
    output_keys: Sequence[str] = (),
) -> None:
    """Emit S3/R2 dataset inputs and outputs from TaskFlow tasks via HookLineageCollector."""
    collector = get_hook_lineage_collector()
    for key in input_keys:
        logical = normalize_object_key(key)
        collector.add_input_asset(context=context, scheme="s3", asset_kwargs={"bucket": bucket, "key": logical})
    for key in output_keys:
        logical = normalize_object_key(key)
        collector.add_output_asset(context=context, scheme="s3", asset_kwargs={"bucket": bucket, "key": logical})


def _qualify_table(name: str, default_database: str | None) -> str:
    cleaned = name.strip()
    if not cleaned:
        return ""
    if "." in cleaned or not default_database:
        return cleaned
    return f"{default_database}.{cleaned}"
