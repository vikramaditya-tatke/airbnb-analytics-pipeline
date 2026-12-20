"""Stage 3: Stream raw TracingInsights season tar.gz verbatim into S3 Bronze (0 local disk)."""

import shutil
import urllib.request

import structlog
from airflow.sdk import ObjectStoragePath

from .constants import ARCHIVE_TIMEOUT_SECONDS, ARCHIVE_URL_TEMPLATE, AWS_CONN_ID, S3_PREFIX

_CHUNK_BYTES = 8 * 1024 * 1024
_log = structlog.get_logger(component="clickf1.extract")


def sync_season_archive_to_s3(season: int, bucket: str) -> str:
    """Stream TracingInsights/{season}.tar.gz verbatim to S3 Bronze if not already present."""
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
