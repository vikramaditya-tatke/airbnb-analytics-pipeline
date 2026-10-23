# Pipeline verification — 23 October 2026

This is the historical baseline at `7a88f97`, before the ingestion rebuild.
For the current bronze workflow and created bucket, see [INGESTION.md](INGESTION.md)
and [the live ingestion evidence](verification/ingestion-live-2026-10-23.json).

**Verdict: the pipeline does not work end to end at commit `7a88f97`.**

Bronze conversion works on a bounded real dataset. Every real-data silver
transformation fails, the configured S3 bucket does not exist, and the gold
and Airbnb orchestration stages are absent. No production code or cloud
resources were changed during verification.

Machine-readable observations are in
[results-2026-10-23.json](verification/results-2026-10-23.json).
The new [contract checks](../tests/test_pipeline_contracts.py) deliberately
assert expected behavior and currently expose existing defects: **14 fail and
5 pass**. Including the existing DAG tests, the full suite reports **14 failed,
8 passed**. Failures are not marked as expected failures or skipped.

## What was executed

| Check | Result | Evidence and limits |
| --- | --- | --- |
| Locked dependency installation | Pass | `uv sync --frozen`, Python 3.12.12 |
| Configuration integrity | Pass | 363 unique URLs, 121 city/snapshot groups, all three categories per group; DuckDB output paths match silver input paths |
| All configured source URLs | Fail | 309 HEAD responses were HTTP 200; 54 were HTTP 403; all 54 failures were confirmed with streamed GET requests |
| AWS authentication | Pass | STS request succeeded with the existing `aws-personal-prod` SSO profile |
| Configured S3 bucket | Fail | `ListObjectsV2` for `airbnb-analytics-bucket-v2` returned `NoSuchBucket` |
| HTTP → local Parquet | Pass | Both bronze engines read the real Albany listings URL; DuckDB used official extensions staged under `/tmp` after automatic installation failed |
| Local gzip → ZSTD Parquet | Pass | Both engines preserved a modern 64-bit ID and a quoted currency value; Parquet metadata confirmed ZSTD |
| Real bronze → silver | Fail | All three Albany tables failed with `CAST_OVERFLOW`, with either bronze engine |
| Stock Spark session | Partial | Local `range(1).count()` passed; master was `local[*]`; an S3 read failed because `S3AFileSystem` was missing |
| Local services | Unavailable | Docker CLI absent; ClickHouse HTTP port 8123 and Spark UI port 8083 refused connections |
| DAG import and metadata tests | Pass for example only | Explicitly loading `dags/` found only `example_astronauts`, with no import errors |
| Gold tables, ingestion, KPIs | Missing | No ClickHouse table/ingestion/materialized-view implementation is present |

An HTTP 200 response establishes availability at verification time, not schema
validity for every source. Full data conversion was intentionally bounded to
Albany, snapshot `2025-08-04`:

| Table | Input rows | DuckDB bronze | Polars bronze | Silver from either engine |
| --- | ---: | --- | --- | --- |
| Listings | 459 | Pass | Pass | Fail: BIGINT → INT overflow |
| Calendar | 167,535 | Pass | Pass | Fail: BIGINT → INT overflow |
| Reviews | 26,918 | Pass | Pass | Fail: BIGINT → INT overflow |

Each engine processed the same 194,912 input records. Real silver checks used
the actual cleaning functions and forced evaluation with a local Parquet write.
For local DuckDB conversion, only connection setup was replaced to avoid
unnecessary AWS authentication; the ingestion SQL was unchanged. No S3 write
was attempted. These local checks do not establish working S3 ingestion or a
distributed Spark deployment.

## Blocking findings

1. **Modern IDs cannot be processed.** `clean_listings`, `clean_calendar`, and
   `clean_reviews` cast identifiers to `IntegerType`. The sample contains IDs
   such as `1479180592963909643`, which require 64-bit storage. Spark 4's default
   ANSI behavior raises `CAST_OVERFLOW`. Disabling ANSI would hide the error
   rather than preserve the IDs. Use 64-bit identifier columns throughout.

2. **Each silver write deletes previously written cities.**
   `write_to_silver` writes each input file to the same table root using
   `mode("overwrite")`. A real local Spark write of Albany followed by London
   retained only London. Define the snapshot/partition replacement boundary
   and verify reruns, multiple cities, and multiple snapshots before any live
   overwrite.

3. **Failures are reported as success.** Both bronze CLIs returned exit code
   zero when configuration loading failed. `process_bronze_files` returned
   normally for a missing input file. Worker exceptions are also logged and
   swallowed. A scheduler cannot reliably distinguish success from failed or
   incomplete processing. Propagate failures and report stage counts.

4. **The deployment configuration cannot reach its storage.** The configured
   bucket returned `NoSuchBucket`; the account's bucket listing also did not
   contain that name. The stock Spark session references a missing
   `hadoop-aws-3.4.0.jar`; the committed AWS bundle is a Git LFS pointer, not a
   JAR archive. The download helper supplies Hadoop AWS 3.3.4 while installed
   PySpark bundles Hadoop 3.4.1. The runtime needs matching Hadoop/S3A and AWS
   SDK dependencies, as described in
   [Apache's S3A troubleshooting documentation](https://hadoop.apache.org/docs/r3.4.1/hadoop-aws/tools/hadoop-aws/troubleshooting_s3a.html).
   The observed S3 read failed before bucket access with
   `ClassNotFoundException: org.apache.hadoop.fs.s3a.S3AFileSystem`.

5. **54 source URLs are inaccessible.** All three datasets returned HTTP 403
   for Barcelona, Boston, Buenos Aires, Euskadi, Jersey City, London, Madrid,
   Malaga, Mallorca, Melbourne, New York City, Newark, Paris, Santiago,
   Sevilla, Stockholm, Sydney, and Valencia. The JSON results preserve every
   failing URL and its HEAD/GET status. Their cause was not established;
   refresh or repair configuration and recheck access before a complete run.

6. **The advertised final stages are not implemented.** The README labels gold
   as work in progress. No gold creation/ingestion scripts, KPI views, or Airbnb
   DAG exist. The commands in `scripts/DATA_PIPELINE.md` refer to several
   nonexistent files. Passing the astronaut example's DAG tests does not
   verify Airbnb ingestion, transformation, scheduling, or analytics.

## Additional data correctness failures

| Behavior | Reproduced result |
| --- | --- |
| Fractional review rating | `4.9` becomes `4` |
| Price quintiles | All five different test prices receive bucket `1` |
| Historical snapshot metadata | Source snapshot `2025-08-04` becomes the execution date |
| DuckDB calendar availability | Bronze infers BOOLEAN; `True` becomes `available=0, occupied=1` |
| Empty string price | Raises `CAST_INVALID_INPUT` instead of producing a missing value |
| Whitespace-only review | Retained as a valid review |
| Review sentiment | Positive and negative comments both receive polarity `0.0`; sentiment is a placeholder |

DuckDB's configured S3 secret was also inspected with the real setup function:
its provider is `config`, with no credentials supplied in the SQL. It does not
select the `credential_chain` provider needed to resolve the documented SSO
profile automatically. See
[DuckDB's AWS extension documentation](https://duckdb.org/docs/stable/core_extensions/aws).
S3 authentication with that engine remains unverified because the target
bucket is absent.

## Reproduce the contract checks

From the repository root, use Python 3.12 and Java 17 or 21. These Java versions
are supported by [Spark 4.0.1](https://spark.apache.org/docs/4.0.1/).

```bash
uv sync --frozen
# Set JAVA_HOME to an installed Java 17 or Java 21 runtime.
export SPARK_LOCAL_IP=127.0.0.1
export AIRFLOW_HOME="$(mktemp -d /tmp/airbnb-airflow.XXXXXX)"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
uv run --frozen --with pytest python -m pytest tests/ -q --tb=short
```

`pytest` is not declared in the project dependencies, so `--with pytest` supplies
it for the verification command. The new checks use temporary files, generated
fixtures, local Spark, and the real DuckDB/Polars/Spark engines. They do not
require network sources, cloud credentials, ClickHouse, or S3 writes. Spark
needs permission to create loopback connections. The writer retention check
redirects only the destination URI to temporary storage, preserving the actual
Spark write mode and partitioning.

The original test command, without an explicit DAG folder, returned `1 passed,
2 skipped` because it did not discover this repository's DAG. Explicit DAG
selection produced `3 passed`, all concerning the astronaut example.

New test code passes Ruff lint and formatting checks. Repository-wide checks
still find eight pre-existing unused imports in `plugins/dag_summary_plugin.py`
and a formatting issue in `tests/dags/test_dag_example.py`.

Raw execution logs, downloaded data, local Parquet outputs, the isolated Java
runtime, and JUnit XML are under `/tmp/airbnb-verification/` in this session.
The saved verification artifacts contain observations, not guest data.

## What would establish an end-to-end pass

First resolve the ID casts, write boundaries, failure propagation, and incorrect
data transformations. Configure an existing writable test bucket, compatible
S3A dependencies, a supported Java runtime, and reachable services. Repair the
inaccessible sources and implement the gold stage and Airbnb DAG. Then run a
bounded multi-city, multi-snapshot pipeline through S3 and ClickHouse, reconcile
row counts and keys at each stage, query the resulting KPIs, and rerun the same
inputs to establish that data is retained without duplicate results.
