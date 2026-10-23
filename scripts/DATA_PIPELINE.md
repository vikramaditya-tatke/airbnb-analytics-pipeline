# Pipeline implementation map

The current, executable workflow is documented in [the ingestion guide](../docs/INGESTION.md).

1. `airbnb-ingest plan`: resolve and validate dataset identities.
2. `airbnb-ingest bootstrap`: create/harden the owned S3 bucket.
3. `airbnb-ingest run`: download, convert, validate, publish, and commit.
4. `airbnb-ingest verify`: reconcile completion manifests and S3 object versions.

Implementation: `airbnb_pipeline/`. Configuration: `config/ingestion.toml`.
Airflow orchestration: `dags/airbnb_ingestion.py`.

`scripts/bronze_duckdb.py` and `scripts/bronze_polars.py` are compatibility CLI
entry points. They use the same canonical keys and completion protocol.

`scripts/silver_pyspark.py` reads those canonical paths but still has known
correctness and S3-runtime defects. See [the baseline audit](../docs/PIPELINE_VERIFICATION.md).
ClickHouse tables, gold ingestion, materialized views, and dashboards remain
future work; there are no executable gold commands in this repository yet.
