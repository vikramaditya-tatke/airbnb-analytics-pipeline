# Airbnb Analytics Pipeline

A resumable bronze ingestion pipeline for Inside Airbnb data, using Python 3.12,
DuckDB or Polars, S3, and an Airflow 3 TaskFlow DAG.

```text
Inside Airbnb CSV.gz
    → download → convert → validate → publish Parquet → commit manifest
    → S3 bronze → PySpark silver → ClickHouse gold
```

**Status:** bronze ingestion is implemented and verified against real S3. Silver
has known correctness/runtime issues; ClickHouse gold is not implemented. See the
[ingestion guide](docs/INGESTION.md) and the
[baseline verification](docs/PIPELINE_VERIFICATION.md) for that boundary.

## Quick start

Requirements: Python 3.12, `uv`, and an AWS role or valid SSO profile. Bronze does
not require Docker, Java, Spark, DuckDB HTTP extensions, or long-lived AWS keys.

```bash
uv sync --frozen
export AWS_PROFILE=your-profile
aws sso login --profile "$AWS_PROFILE"

# 1. Inspect the selected inputs and output keys; no AWS/network calls.
uv run airbnb-ingest plan --city albany

# 2. Create/harden the bucket; safe to repeat.
uv run airbnb-ingest bootstrap

# 3. Download, convert, validate, and publish three datasets.
uv run airbnb-ingest run --city albany

# 4. Reconcile completion manifests with their S3 objects.
uv run airbnb-ingest verify --city albany

# 5. Repeat: verified completions are skipped without new downloads/writes.
uv run airbnb-ingest run --city albany
```

The configured bucket is **`airbnb-analytics-bucket-v2`**, in **`eu-west-2`**.
Credentials come from the standard boto3 credential chain; `--profile PROFILE`
is also supported on every subcommand.

## Selection and engines

```bash
uv run airbnb-ingest run --city albany --table listings --snapshot 2025-08-04
uv run airbnb-ingest run --city albany --engine polars
uv run airbnb-ingest plan --city albany --city amsterdam
uv run python -m airbnb_pipeline plan --city albany
```

Both engines share the same raw-string schema, dataset identities, output keys,
and completion manifests. Switching engines preserves existing completions.

Omitting filters selects every entry in `config/cities.json`. The historical
configuration contains 54 URLs that returned HTTP 403 during verification;
update those sources or select reachable cities before a complete run. Failed
jobs are reported and exit nonzero; completed jobs remain resumable.

## Configuration and storage

[config/ingestion.toml](config/ingestion.toml) controls the bucket, region, source
configuration, engine, concurrency, retries, work directory, and reports.
Paths resolve relative to that TOML file. Pass `--config /path/to/ingestion.toml`
for a separate environment.

```text
s3://airbnb-analytics-bucket-v2/
├── bronze/city=albany/snapshot_date=2025-08-04/listings.parquet
└── _manifests/bronze/city=albany/snapshot_date=2025-08-04/listings.json
```

Each city/snapshot/table is an independent commit. S3 conditional writes protect
both data and manifests from replacement, including multipart uploads. Interrupted
publishes can resume from validated object metadata. Reports are saved under
`reports/ingestion/`; logs expose the current step and dataset.

The old `scripts/bronze_duckdb.py` and `scripts/bronze_polars.py` commands delegate
to the same runner. Their former direct-conversion Python helper APIs have been
replaced by `airbnb_pipeline.ingestion.convert_to_parquet` and `ingest_one`.
Silver's input-path resolver understands the new canonical bronze paths; its
remaining transformations are covered by the separate diagnostic checks.

## Airflow

[dags/airbnb_ingestion.py](dags/airbnb_ingestion.py) defines the manually triggered
`airbnb_bronze_ingestion` DAG:

```text
discover → ingest.expand(dataset=...) → verify
```

It defaults to Albany's three datasets, limits mapped ingestion to two concurrent
tasks, and permits one active DAG run. Set `AIRBNB_INGESTION_CONFIG` to a shared
config path if needed. Install this project and expose the same configuration
and AWS credentials on every worker. Bootstrap the bucket before triggering it.
The DAG was imported and its dependencies tested; a deployed Airflow scheduler
execution has not been verified.

## Validation

```bash
# Ingestion behavior, crash recovery, races, multipart, failures, and DAG imports.
AIRFLOW_HOME=/tmp/airbnb-test-airflow \
AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags" \
uv run pytest tests/test_ingestion.py tests/test_ingestion_dag.py tests/dags/ -q

uv run ruff check airbnb_pipeline dags/airbnb_ingestion.py tests/test_ingestion*.py
uv run ruff format --check airbnb_pipeline dags/airbnb_ingestion.py tests/test_ingestion*.py
```

These ingestion and DAG checks pass. The full diagnostic suite,
`tests/test_pipeline_contracts.py`, also exercises unfinished silver behavior
and still reports 12 failures. Running it requires Java 17/21 and local Spark.
Do not interpret successful bronze ingestion as a verified silver/gold pipeline.

The [live ingestion evidence](docs/verification/ingestion-live-2026-10-23.json)
records row counts, S3 versions, checksums, bucket settings, and the rerun result.
