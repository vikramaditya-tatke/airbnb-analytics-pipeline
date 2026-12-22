"""Monthly Airflow backfill DAG: Raw S3 Bronze tar.gz -> Hive Silver Parquet -> ClickHouse Gold -> Cosmos dbt."""

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from airflow.sdk import Asset, Variable, chain, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowSkipException
from cosmos import (
    DbtTaskGroup,
    ExecutionConfig,
    ExecutionMode,
    InvocationMode,
    ProfileConfig,
    ProjectConfig,
    RenderConfig,
    TestBehavior,
)
from cosmos.profiles import ClickhouseUserPasswordProfileMapping

from include.clickf1.clickhouse_operator import ClickHouseOperator
from include.clickf1.constants import (
    AWS_CONN_ID,
    CLICKHOUSE_CONN_ID,
    CLICKHOUSE_DATABASE,
    GOLD_TABLES,
    STREAM_NAMES,
)
from include.clickf1.dbt_metrics import log_dbt_clickhouse_metrics
from include.clickf1.extract import extract_month_json_to_s3, sync_season_archive_to_s3
from include.clickf1.lineage import record_s3_task_lineage
from include.clickf1.source_structure import (
    TracingInsightsDiscovery,
    finalize_source_structure,
)
from include.clickf1.sql_blocks import (
    build_silver_entity_parameters,
    gold_entity_parameters,
    gold_sql_statements,
    silver_sql_statement,
)

_ENTITIES = ("drivers", *STREAM_NAMES)
_GOLD_ASSETS = {
    entity: Asset(f"clickhouse://{CLICKHOUSE_DATABASE}/{GOLD_TABLES[entity]}")
    for entity in _ENTITIES
}

_DBT_PROJECT_DIR = Path(__file__).resolve().parents[1] / "include" / "clickf1_dbt"

_DBT_PROFILE_CONFIG = ProfileConfig(
    profile_name="clickf1",
    target_name="prod",
    profile_mapping=ClickhouseUserPasswordProfileMapping(
        conn_id=CLICKHOUSE_CONN_ID,
        profile_args={"schema": CLICKHOUSE_DATABASE, "driver": "http"},
    ),
)

_DBT_EXECUTION_CONFIG = ExecutionConfig(
    execution_mode=ExecutionMode.LOCAL,
    invocation_mode=InvocationMode.SUBPROCESS,
    dbt_executable_path="/usr/local/airflow/dbt_venv/bin/dbt",
)

_DBT_RENDER_CONFIG = RenderConfig(
    emit_datasets=True,
    test_behavior=TestBehavior.BUILD,
    exclude=["tag:clickhouse_mv"],
)

_SYNC_BRONZE_DOC = """
### Sync Bronze: Messy GitHub Tree → Clean S3 Tarball

**Upstream source (messy):**
- TracingInsights stores each F1 season as tens of thousands of small JSON files
  (`{GP}/{Session}/{Driver}/{lap}_tel.json`, `laptimes.json`, `rcm.json`, `drivers.json`).
- Race dates and FIA round numbers live in a separate `Stats/{season}/events.json` repo,
  while Grand Prix, session, driver, and lap metadata live in folder/file paths rather
  than inside the JSON bodies.

**Flow in this task:**
1. **Identify & finalize:** Match `logical_date` (`season`, `month`) against FIA
   `events.json` (off-season months raise `AirflowSkipException`), inspect only that
   month's Grand Prix Git subtrees, and build the `{grand_prix: round_number}` lookup.
2. **Sync Bronze tarball (zero local disk):** Stream `TracingInsights/{season}.tar.gz`
   verbatim to `s3://{bucket}/clickf1/bronze/season={season}.tar.gz` once per season
   via `ObjectStoragePath` (no-op if already present).
3. **Emit per-entity ClickHouse parameters:** Return `drivers`, `telemetry`, `laps`, and
   `race_control` parameter dicts so downstream `ClickHouseOperator` tasks read the S3
   `.tar.gz` natively via `::` globbing, `_file`, and `ARRAY JOIN` into Hive-partitioned
   Silver Parquet (`silver/{entity}/season=YYYY/month=MM/data.parquet`) and Gold tables.
"""


@dag(
    dag_id="clickf1_pipeline",
    description=(
        "Monthly backfillable ClickF1 pipeline driven by logical_date: "
        "GitHub tar.gz -> S3 Bronze -> Hive Silver Parquet -> ClickHouse Gold + dictGet -> Cosmos dbt"
    ),
    doc_md=_SYNC_BRONZE_DOC,
    schedule="@monthly",
    start_date=datetime(2018, 3, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    default_args={
        "owner": "clickf1",
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
        "retry_exponential_backoff": True,
    },
    tags=["clickf1", "clickhouse", "dbt", "cosmos", "monthly-backfill"],
)
def clickf1_pipeline():
    @task(doc_md=_SYNC_BRONZE_DOC)
    def sync_f1_archive() -> dict[str, Any]:
        ctx = get_current_context()
        logical_date: datetime = ctx["logical_date"]
        with TracingInsightsDiscovery(logical_date.year, logical_date.month) as discovery:
            raw_structure = discovery.identify()
        if not raw_structure["paths"]:
            raise AirflowSkipException(
                f"No Grand Prix rounds scheduled in {logical_date.year}-{logical_date.month:02d}"
            )
        manifest = finalize_source_structure(raw_structure)
        s3_bucket = Variable.get("clickf1_s3_bucket")
        bronze_key = sync_season_archive_to_s3(manifest["season"], s3_bucket)
        record_s3_task_lineage(ctx, bucket=s3_bucket, output_keys=[bronze_key])
        return {"bronze_key": bronze_key, "manifest": manifest}

    @task(multiple_outputs=True)
    def extract_f1_json(archive_info: dict[str, Any]) -> dict[str, dict[str, Any]]:
        ctx = get_current_context()
        manifest: dict[str, Any] = archive_info["manifest"]
        s3_bucket = Variable.get("clickf1_s3_bucket")
        s3_endpoint = Variable.get("clickf1_s3_endpoint")
        json_keys = extract_month_json_to_s3(
            bucket=s3_bucket,
            bronze_key=archive_info["bronze_key"],
            season=manifest["season"],
            month=manifest["month"],
            gp_names=list(manifest["round_lookup"].keys()),
        )
        record_s3_task_lineage(
            ctx,
            bucket=s3_bucket,
            input_keys=[archive_info["bronze_key"]],
            output_keys=list(json_keys.values()),
        )
        entity_params = build_silver_entity_parameters(
            s3_bucket=s3_bucket,
            json_keys=json_keys,
            manifest=manifest,
            s3_endpoint=s3_endpoint,
        )
        return entity_params

    archive_info = sync_f1_archive()
    entity_params = extract_f1_json(archive_info)

    parquet_tasks = [
        ClickHouseOperator(
            task_id=f"build_{entity}_parquet",
            conn_id=CLICKHOUSE_CONN_ID,
            aws_conn_id=AWS_CONN_ID,
            deferrable=True,
            sql=silver_sql_statement(entity),
            parameters=entity_params[entity],
        )
        for entity in _ENTITIES
    ]

    load_tasks = [
        ClickHouseOperator(
            task_id=f"load_{GOLD_TABLES[entity]}",
            conn_id=CLICKHOUSE_CONN_ID,
            aws_conn_id=AWS_CONN_ID,
            deferrable=True,
            sql=gold_sql_statements(entity),
            parameters=gold_entity_parameters(entity),
            outlets=[_GOLD_ASSETS[entity]],
        )
        for entity in _ENTITIES
    ]

    dbt_f1_marts = DbtTaskGroup(
        group_id="dbt_f1_marts",
        project_config=ProjectConfig(
            dbt_project_path=_DBT_PROJECT_DIR,
            install_dbt_deps=False,
        ),
        profile_config=_DBT_PROFILE_CONFIG,
        execution_config=_DBT_EXECUTION_CONFIG,
        render_config=_DBT_RENDER_CONFIG,
        operator_args={
            "install_deps": False,
            "quiet": True,
            "callback": log_dbt_clickhouse_metrics,
        },
    )

    for parquet_task, load_task in zip(parquet_tasks, load_tasks, strict=True):
        chain(parquet_task, load_task, dbt_f1_marts)


dag_instance = clickf1_pipeline()
