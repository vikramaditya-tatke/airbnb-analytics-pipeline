# Stepped, idempotent bronze ingestion

The ingestion unit is one Inside Airbnb **city, snapshot date, and table**.
The pipeline preserves raw fields, validates the resulting Parquet, and commits
an immutable S3 payload followed by a completion manifest. CLI and Airflow call
the same functions. Neither creates a second implementation of the workflow.

## 1. Install and configure

```bash
uv sync --frozen
export AWS_PROFILE=your-profile
aws sso login --profile "$AWS_PROFILE"
```

Use an existing IAM role in deployment environments. No credentials are stored
in configuration, manifests, or source code. `--profile PROFILE` overrides the
standard boto3 profile selection for a CLI invocation.

Edit [config/ingestion.toml](../config/ingestion.toml), or pass `--config PATH`.
The checked-in configuration uses `airbnb-analytics-bucket-v2` in `eu-west-2`.
Every configured local path resolves relative to the TOML file. Concurrency
defaults to two datasets; each DuckDB conversion has two threads and a 512 MB
memory limit. Provide enough disk for compressed inputs, Parquet, and spill
files for each concurrent job. Polars uses its own streaming execution engine.

## 2. Plan the work

```bash
uv run airbnb-ingest plan --city albany
uv run airbnb-ingest plan --city albany --table reviews --snapshot 2025-08-04
```

Planning validates HTTPS source URLs, dates, city slugs, known table names, and
output identity collisions. Country-wide feeds such as Ireland use the feed's
location slug as their city partition. Duplicate identical URLs collapse to one
job; two different URLs claiming the same city/snapshot/table are rejected.

`plan` performs no network or AWS calls. Source availability is checked during
download. Omitted filters select the entire historical URL configuration;
unknown filters and empty selections fail instead of silently doing no work.

## 3. Bootstrap the bucket

```bash
uv run airbnb-ingest bootstrap
```

Bootstrap gets the authenticated account from STS and checks bucket ownership
and region. It creates an absent bucket, then applies the managed baseline:

- Block all forms of public access; enforce bucket-owner ownership and disable ACLs.
- Use SSE-S3 encryption (`AES256`) and enable versioning.
- Deny insecure transport, with the AWS-documented service-principal exception.
- Abort unfinished multipart uploads after seven days. Data and historical
  versions have no automatic expiration.
- Tag the bucket for this project.

Rerunning bootstrap reaches the same configuration. Other policy statements,
tags, and lifecycle rules are preserved. It refuses to operate on another
account's bucket or one in a different region. It does not modify IAM users,
roles, or credentials. The transport policy follows
[AWS's S3 condition-key guidance](https://docs.aws.amazon.com/AmazonS3/latest/userguide/amazon-s3-policy-keys.html).

Separate bootstrap permissions from runtime permissions in production. Scope
the ingestion role to this bucket, its configured data prefix, and corresponding
manifest prefix; it needs reads, conditional writes, multipart uploads/aborts,
and bucket-location access. S3 must permit listing the relevant prefixes for
missing objects to be distinguishable from access-denied responses. Consumers
can use a separate read-only role.

Storage, requests, retained versions, and unfinished multipart parts incur the
normal [S3 charges](https://aws.amazon.com/s3/pricing/). Default reruns do not
write new data versions. Define an explicit retention policy when the project
has retention requirements. Enable S3 access logging, CloudTrail data events,
and relevant CloudWatch metrics/alerts for production monitoring, using
encrypted log destinations; these are recommendations, not resources created
by bootstrap. See [S3 monitoring](https://docs.aws.amazon.com/AmazonS3/latest/userguide/monitoring-overview.html).

## 4. Ingest or resume

```bash
uv run airbnb-ingest run --city albany
uv run airbnb-ingest run --city albany --engine polars
```

For each selected dataset, the runner executes these steps:

| Step | Action | Failure behavior |
| --- | --- | --- |
| Check completion | Read the manifest and reconcile the current S3 object | Reject changed, missing, or conflicting committed objects |
| Download | Stream the gzip response into a private temporary work directory; calculate SHA-256 | Retry transient transport/HTTP failures; reject permanent failures such as 403 |
| Convert | Read the complete CSV with DuckDB or Polars and write ZSTD Parquet | Propagate parser, encoding, and resource errors |
| Validate | Independently inspect Parquet schema, rows, IDs, dates, compression, size, and hash with DuckDB | Publish nothing when validation fails |
| Publish | Upload the whole validated object with an S3 create-only condition | An existing conflicting object is never replaced |
| Commit | Create the completion manifest and reconcile it with S3 | A retry can finish a manifest missing after an interrupted publish |

Only transient HTTP failures retry automatically (408, 429, 500, 502, 503, 504,
and transport failures). Each retry opens a fresh local file. Attempts and
timeouts are configurable. AWS calls use bounded standard SDK retries. URLs
must belong to `data.insideairbnb.com`; redirects are not followed.

Both engines preserve CSV fields as nullable strings: IDs retain all digits,
dates retain their source text, prices retain currency symbols, and calendar
flags remain strings. CSV missing fields become null. This removes the previous
engine-dependent boolean and numeric inference. Numeric/date business casts
belong in silver. Bronze does not deduplicate or add calculated analytics.

Validation requires table-specific columns, at least one row, positive IDs that
fit signed 64-bit storage, parseable required dates, all-string source columns,
and ZSTD compression. Price and comment values may be missing. Source and
Parquet hashes bind provenance and the uploaded payload; S3 validates transfer
checksums as well. These checks do not implement complete business validation.

## Storage and completion protocol

```text
bronze/
  city=albany/snapshot_date=2025-08-04/
    listings.parquet
    calendar.parquet
    reviews.parquet
_manifests/bronze/
  city=albany/snapshot_date=2025-08-04/
    listings.json
    calendar.json
    reviews.json
```

Keys are independent of engine, wall-clock time, and run ID. Each manifest
contains the source identity, contract version, publication time, object key,
ETag, S3 version ID, byte count, row count, source hash, output hash, schema hash,
and the producing engine. Data-object metadata contains enough validation
evidence to reconstruct a missing manifest without downloading the source again.

Both data and manifest writes use `If-None-Match: *`. Larger data files use
multipart upload with the same condition at completion, per
[S3 conditional-write support](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html).
Concurrent writers can do duplicate conversion work, but they cannot publish
duplicate keys or replace each other's committed payload. The losing writer
reconciles the winner; differing source-content hashes fail closed.

| Existing state | Next run |
| --- | --- |
| No data or manifest | Download, validate, upload, commit |
| Validated data, no manifest | Recover and commit without redownload or data rewrite |
| Manifest and data agree | Skip without source download or S3 writes |
| Unmanaged data at the target key | Fail; preserve the existing object |
| Committed data is missing or changed | Fail; require operator investigation |
| Changed source URL/contract at an existing key | Fail; require a separate revision/prefix |

Snapshots are treated as immutable after commit. A rerun does not contact the
publisher to detect later corrections to the same URL. Use a separately
configured prefix/contract for an intentional new ingestion revision; the CLI
has no destructive overwrite switch. Conditional writes protect this
application's publishes; they are not an S3 Object Lock retention policy.

Consumers should read completed manifest entries, or run `verify` on the entire
selected set before consuming its files. Completion is per dataset; three
tables and multiple cities are not committed as one S3 transaction. Silver's
path resolver has been updated for the new layout, but its known transformation
and S3A runtime defects remain separate work.

## 5. Verify and inspect results

```bash
uv run airbnb-ingest verify --city albany
uv run airbnb-ingest run --city albany
```

The second command should report `ingested=0, skipped=3, recovered=0, failed=0`
after a completed Albany run. Run reports use unique run IDs under
`reports/ingestion/`; their dataset outcomes are `ingested`, `skipped`,
`recovered`, or `failed`. Any failed dataset makes the CLI exit 1. JSON progress
logs go to stderr, and the final JSON result goes to stdout. Preflight/config
errors emit a failed JSON error and exit nonzero before a batch starts.

Temporary conversion directories are removed on normal success and exceptions.
A hard process termination may leave a work directory behind; remove abandoned
directories only after confirming no worker is using them. Unfinished S3
multipart uploads are aborted on handled failures and eventually by lifecycle
cleanup after a hard termination.

The [live verification record](verification/ingestion-live-2026-10-23.json)
contains actual S3 row counts, object versions, checksum reconciliation, security
settings, repeated bootstrap, and the cross-engine skip result. Only the bounded
Albany run was performed; the full historical input set was not ingested.

## Airflow and code map

The manual `airbnb_bronze_ingestion` DAG uses `discover → mapped ingest → verify`,
defaults to Albany, permits two concurrent mapped ingestion tasks, and retries
failed tasks twice. Configure `AIRBNB_INGESTION_CONFIG`, this package, and AWS
credentials consistently on every worker. Bucket creation stays outside the
DAG. The DAG imports and dependencies are tested; a deployed scheduler run was
not performed in this environment.

| Module | Responsibility |
| --- | --- |
| `models.py` | Frozen dataset identity, enums, and raw contract |
| `config.py` | TOML settings, path resolution, deterministic selection |
| `ingestion.py` | Download, conversion, validation, per-dataset recovery, batch reporting |
| `storage.py` | Account-scoped bucket setup, conditional publication, manifest reconciliation |
| `cli.py` | Explicit stages, JSON output, meaningful exit status |
| `dags/airbnb_ingestion.py` | Airflow 3 TaskFlow orchestration using the same ingestion core |

Tests cover both real converters, 64-bit IDs, UTF-8/multiline reviews, rerun
version stability, engine switching, crashes before manifest commit, concurrent
writers, integrity damage, access-denied handling, HTTP failure/retry behavior,
multipart completion/abort, and configuration selection. S3 is emulated in unit
tests; the separate live record verifies actual AWS behavior. Moto does not
evaluate the real transport-policy condition correctly, so object-behavior
fixtures remove that policy only inside the emulator. Bootstrap's policy is
asserted separately and is enforced on the actual bucket.
