"""Bronze archive sync and single-pass monthly JSONL extraction (0 local disk)."""

from compression import zstd
from contextlib import ExitStack
import json
import shutil
import tarfile
import urllib.request

import structlog
from airflow.sdk import ObjectStoragePath

from .constants import (
    ARCHIVE_TIMEOUT_SECONDS,
    ARCHIVE_URL_TEMPLATE,
    AWS_CONN_ID,
    S3_PREFIX,
    STREAM_NAMES,
)

_CHUNK_BYTES = 8 * 1024 * 1024
_ENTITIES = ("drivers", *STREAM_NAMES)
_EXACT_ENTITY_FILES: dict[str, str] = {
    "drivers.json": "drivers",
    "laptimes.json": "laps",
    "rcm.json": "race_control",
}
_log = structlog.get_logger(component="clickf1.extract")


def _classify_entity(filename: str) -> str | None:
    """Map an archive member basename to its target ClickF1 entity name."""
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
        destination.open("wb") as sink,
    ):
        shutil.copyfileobj(response, sink, length=_CHUNK_BYTES)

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

    with ExitStack() as stack:
        writers: dict[str, zstd.ZstdFile] = {}
        for entity, s3_key in json_keys.items():
            destination = ObjectStoragePath(f"s3://{bucket}/{s3_key}", conn_id=AWS_CONN_ID)
            raw_stream = stack.enter_context(destination.open("wb"))
            zstd_writer = stack.enter_context(zstd.ZstdFile(raw_stream, "wb"))
            writers[entity] = zstd_writer

        archive_path = ObjectStoragePath(f"s3://{bucket}/{bronze_key}", conn_id=AWS_CONN_ID)
        archive_stream = stack.enter_context(archive_path.open("rb"))
        archive = stack.enter_context(tarfile.open(fileobj=archive_stream, mode="r|gz"))

        for member in archive:
            if not member.isfile() or not member.name.endswith(".json"):
                continue
            parts = member.name.split("/")
            if len(parts) not in (4, 5) or parts[1] not in gp_set:
                continue
            entity = _classify_entity(parts[-1])
            if entity is None:
                continue
            extracted = archive.extractfile(member)
            if extracted is None:
                continue
            raw_body = extracted.read().strip()
            if not raw_body.startswith(b"{"):
                continue
            prefix = f'{{"_file":{json.dumps(member.name)},'.encode()
            writers[entity].write(prefix + raw_body[1:] + b"\n")
            counts[entity] += 1

    _log.info("bronze.json_extracted", season=season, month=month, counts=counts)
    return json_keys
