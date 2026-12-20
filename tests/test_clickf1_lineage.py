"""Unit tests for ClickF1 OpenLineage SQL, R2/S3, and runtime statistics extraction."""

from unittest.mock import patch

import pytest

from include.clickf1.lineage import (
    DatasetRef,
    build_clickhouse_operator_lineage,
    normalize_object_key,
    parse_clickhouse_sql_lineage,
    parse_s3_url,
)
from include.clickf1.sql_blocks import gold_sql_statements, silver_sql_statement

_R2_ENDPOINT = "https://acct123.r2.cloudflarestorage.com"
_BUCKET = "vikram-de-portfolio-clickhouse"
_CH_NS = "clickhouse://host.containers.internal:8123"


@pytest.mark.parametrize(
    ("raw_key", "expected"),
    [
        ("clickf1/bronze/season=2026.tar.gz", "clickf1/bronze"),
        (
            "clickf1/bronze_json/season=2026/month=03/telemetry.jsonl.zst",
            "clickf1/bronze_json/telemetry",
        ),
        (
            "clickf1/silver/telemetry/season=2026/month=03/data.parquet",
            "clickf1/silver/telemetry",
        ),
    ],
)
def test_normalize_object_key(raw_key: str, expected: str) -> None:
    assert normalize_object_key(raw_key) == expected


def test_parse_s3_url_handles_r2_https_and_s3_schemes() -> None:
    https_ref = parse_s3_url(
        f"{_R2_ENDPOINT}/{_BUCKET}/clickf1/silver/laps/season=2026/month=03/data.parquet"
    )
    s3_ref = parse_s3_url(
        f"s3://{_BUCKET}/clickf1/silver/laps/season=2026/month=03/data.parquet"
    )
    assert https_ref == DatasetRef(namespace=f"s3://{_BUCKET}", name="clickf1/silver/laps")
    assert s3_ref == https_ref


@pytest.mark.parametrize("entity", ("drivers", "telemetry", "laps", "race_control"))
def test_silver_sql_lineage_extracts_r2_json_to_parquet(entity: str) -> None:
    sql = silver_sql_statement(entity)
    params = {
        "bronze_json_url": (
            f"{_R2_ENDPOINT}/{_BUCKET}/clickf1/bronze_json/season=2026/month=03/{entity}.jsonl.zst"
        ),
        "silver_url": (
            f"{_R2_ENDPOINT}/{_BUCKET}/clickf1/silver/{entity}/season=2026/month=03/data.parquet"
        ),
        "ak": "SECRET_ACCESS_KEY",
        "sk": "SECRET_SECRET_KEY",
        "st": "SECRET_SESSION_TOKEN",
    }
    inputs, outputs = parse_clickhouse_sql_lineage(
        [sql],
        parameters=params,
        clickhouse_namespace=_CH_NS,
        default_database="f1",
    )
    assert inputs == [DatasetRef(namespace=f"s3://{_BUCKET}", name=f"clickf1/bronze_json/{entity}")]
    assert outputs == [DatasetRef(namespace=f"s3://{_BUCKET}", name=f"clickf1/silver/{entity}")]


@pytest.mark.parametrize(
    ("entity", "gold_table", "uses_dict"),
    [
        ("drivers", "f1.drivers", False),
        ("telemetry", "f1.telemetry_samples", True),
        ("laps", "f1.laps", True),
        ("race_control", "f1.race_control_events", False),
    ],
)
def test_gold_sql_lineage_extracts_parquet_dict_and_gold_table(
    entity: str, gold_table: str, uses_dict: bool
) -> None:
    statements = gold_sql_statements(entity)
    params = {
        "silver_url": (
            f"{_R2_ENDPOINT}/{_BUCKET}/clickf1/silver/{entity}/season=2026/month=03/data.parquet"
        ),
    }
    inputs, outputs = parse_clickhouse_sql_lineage(
        statements,
        parameters=params,
        clickhouse_namespace=_CH_NS,
        default_database="f1",
    )
    expected_inputs = [DatasetRef(namespace=f"s3://{_BUCKET}", name=f"clickf1/silver/{entity}")]
    if uses_dict:
        expected_inputs.append(DatasetRef(namespace=_CH_NS, name="f1.drivers_dict"))

    assert inputs == expected_inputs
    assert DatasetRef(namespace=_CH_NS, name=gold_table) in outputs


def test_build_clickhouse_operator_lineage_attaches_stats_and_redacts_secrets() -> None:
    sql = silver_sql_statement("drivers")
    params = {
        "bronze_json_url": (
            f"{_R2_ENDPOINT}/{_BUCKET}/clickf1/bronze_json/season=2026/month=03/drivers.jsonl.zst"
        ),
        "silver_url": (
            f"{_R2_ENDPOINT}/{_BUCKET}/clickf1/silver/drivers/season=2026/month=03/data.parquet"
        ),
        "ak": "DO_NOT_LEAK_AK",
        "sk": "DO_NOT_LEAK_SK",
    }
    summary = {
        "read_rows": 14,
        "written_rows": 280,
        "statements": [{"read_bytes": 4096, "written_bytes": 8192}],
    }
    with patch("include.clickf1.lineage.resolve_clickhouse_namespace", return_value=_CH_NS):
        lineage = build_clickhouse_operator_lineage(
            statements=[sql],
            parameters=params,
            conn_id="clickhouse_default",
            database="f1",
            execution_summary=summary,
        )

    assert len(lineage.inputs) == 1
    assert len(lineage.outputs) == 1
    assert lineage.inputs[0].inputFacets["inputStatistics"].rowCount == 14
    assert lineage.inputs[0].inputFacets["inputStatistics"].size == 4096
    assert lineage.outputs[0].outputFacets["outputStatistics"].rowCount == 280
    assert lineage.outputs[0].outputFacets["outputStatistics"].size == 8192
    query = lineage.job_facets["sql"].query
    assert "DO_NOT_LEAK_AK" not in query
    assert "DO_NOT_LEAK_SK" not in query
