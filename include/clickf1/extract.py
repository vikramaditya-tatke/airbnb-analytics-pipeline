"""Bronze archive sync and single-pass monthly JSONL extraction."""

from compression import zstd
from contextlib import ExitStack
from pathlib import Path
import shutil
import tarfile
import tempfile
import time
import urllib.request

import orjson
import structlog
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.sdk import ObjectStoragePath

from .constants import (
    ARCHIVE_TIMEOUT_SECONDS,
    ARCHIVE_URL_TEMPLATE,
    AWS_CONN_ID,
    S3_PREFIX,
    STREAM_NAMES,
)

_CHUNK_BYTES = 8 * 1024 * 1024
_PROGRESS_INTERVAL = 2_000
_ENTITIES = ("drivers", *STREAM_NAMES)
_EXACT_ENTITY_FILES: dict[str, str] = {
    "drivers.json": "drivers",
    "laptimes.json": "laps",
    "rcm.json": "race_control",
}
_log = structlog.get_logger(component="clickf1.extract")


def _match_entity(member: tarfile.TarInfo, gp_set: set[str]) -> str | None:
    """Return the entity name for a matching archive member, or None to skip."""
    if not member.isfile():
        return None
    parts = member.name.split("/")
    if len(parts) not in (4, 5) or parts[1] not in gp_set:
        return None
    filename = parts[-1]
    if filename.endswith("_tel.json"):
        return "telemetry"
    return _EXACT_ENTITY_FILES.get(filename)


def sync_season_archive_to_s3(season: int, bucket: str) -> str:
    """Stream TracingInsights/{season}.tar.gz verbatim to Bronze if not already present."""
    bronze_key = f"{S3_PREFIX}/bronze/season={season}.tar.gz"
    destination = ObjectStoragePath(f"s3://{bucket}/{bronze_key}", conn_id=AWS_CONN_ID)
    if destination.exists():
        _log.info("bronze.archive_cached", season=season, s3_key=bronze_key)
        return bronze_key

    request = urllib.request.Request(
        ARCHIVE_URL_TEMPLATE.format(season=season),
        headers={"User-Agent": "clickf1"},
    )
    with (
        urllib.request.urlopen(request, timeout=ARCHIVE_TIMEOUT_SECONDS) as response,
        tempfile.NamedTemporaryFile(suffix=".tar.gz") as tmp_file,
    ):
        shutil.copyfileobj(response, tmp_file, length=_CHUNK_BYTES)
        tmp_file.flush()
        S3Hook(aws_conn_id=AWS_CONN_ID).load_file(
            filename=tmp_file.name,
            key=bronze_key,
            bucket_name=bucket,
            replace=True,
        )

    _log.info("bronze.archive_synced", season=season, s3_key=bronze_key)
    return bronze_key


def extract_month_json_to_s3(
    *,
    bucket: str,
    bronze_key: str,
    season: int,
    month: int,
    gp_names: list[str],
) -> dict[str, str]:
    """Stream-extract one month's GP JSON files into 4 ZSTD JSONL files in one tar pass."""
    gp_set = set(gp_names)
    json_keys = {
        entity: f"{S3_PREFIX}/bronze_json/season={season}/month={month:02d}/{entity}.jsonl.zst"
        for entity in _ENTITIES
    }
    counts = dict.fromkeys(_ENTITIES, 0)
    scanned_members = 0
    started_at = time.monotonic()

    _log.info(
        "bronze.json_extract_started",
        season=season,
        month=month,
        bronze_key=bronze_key,
        grand_prix=gp_names,
    )

    with tempfile.TemporaryDirectory(prefix="clickf1_json_") as tmp_dir:
        local_paths = {entity: Path(tmp_dir) / f"{entity}.jsonl.zst" for entity in _ENTITIES}

        with ExitStack() as stack:
            writers = {
                entity: stack.enter_context(zstd.ZstdFile(path, "wb"))
                for entity, path in local_paths.items()
            }
            archive_path = ObjectStoragePath(f"s3://{bucket}/{bronze_key}", conn_id=AWS_CONN_ID)
            archive_stream = stack.enter_context(archive_path.open("rb"))
            archive = stack.enter_context(tarfile.open(fileobj=archive_stream, mode="r|gz"))

            for member in archive:
                scanned_members += 1
                entity = _match_entity(member, gp_set)
                if entity is None:
                    continue
                raw_body = archive.extractfile(member).read().strip()  # type: ignore[union-attr]
                prefix = b'{"_file":' + orjson.dumps(member.name) + b","
                writers[entity].write(prefix + raw_body[1:] + b"\n")
                counts[entity] += 1
                total_written = sum(counts.values())
                if total_written % _PROGRESS_INTERVAL == 0:
                    _log.info(
                        "bronze.json_extract_progress",
                        season=season,
                        month=month,
                        scanned_members=scanned_members,
                        written_files=total_written,
                        counts=counts,
                        elapsed_s=round(time.monotonic() - started_at, 1),
                    )

        s3_hook = S3Hook(aws_conn_id=AWS_CONN_ID)
        for entity, path in local_paths.items():
            s3_hook.load_file(
                filename=str(path),
                key=json_keys[entity],
                bucket_name=bucket,
                replace=True,
            )

    _log.info(
        "bronze.json_extracted",
        season=season,
        month=month,
        scanned_members=scanned_members,
        counts=counts,
        elapsed_s=round(time.monotonic() - started_at, 1),
        json_keys=json_keys,
    )
    return json_keys
