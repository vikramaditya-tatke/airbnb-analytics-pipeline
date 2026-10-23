#!/usr/bin/env python3
"""Compatibility CLI for the shared, idempotent bronze ingestion runner.

Example: uv run python scripts/bronze_polars.py --city albany --profile PROFILE
For explicit bootstrap/plan/verify stages, use ``airbnb-ingest --help``.
"""

import sys
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from airbnb_pipeline.cli import main as ingestion_main
from airbnb_pipeline.models import Dataset


def get_s3_uri(url: str, bucket_name: str) -> str:
    """Both engines share the canonical bronze key and completion manifest."""
    return f"s3://{bucket_name}/{Dataset.from_url(url).data_key()}"


def main() -> int:
    return ingestion_main(["run", "--engine", "polars", *sys.argv[1:]])


if __name__ == "__main__":
    sys.exit(main())
