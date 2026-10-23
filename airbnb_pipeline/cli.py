"""Command-line stages; exit status is part of the ingestion contract."""

import argparse
import json
import logging
import sys
from dataclasses import replace
from pathlib import Path

from botocore.exceptions import BotoCoreError, ClientError

from . import __version__
from .config import DEFAULT_CONFIG, load_settings, plan_datasets
from .ingestion import run_ingestion
from .models import Engine, IntegrityError, Table
from .storage import create_store


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(description=__doc__)
    root.add_argument("--version", action="version", version=__version__)
    commands = root.add_subparsers(dest="command", required=True)
    for name, help_text in (
        ("bootstrap", "Create/harden the configured S3 bucket"),
        ("plan", "Print selected datasets and keys without network access"),
        ("run", "Ingest/resume datasets and save a structured run report"),
        ("verify", "Check completion manifests against S3 data"),
    ):
        command = commands.add_parser(name, help=help_text)
        command.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
        command.add_argument(
            "--profile", help="AWS profile; otherwise use the credential chain"
        )
        if name != "bootstrap":
            command.add_argument(
                "--city", action="append", help="Repeat to select city slugs"
            )
            command.add_argument("--table", choices=list(Table), action="append")
            command.add_argument(
                "--snapshot", action="append", help="Repeat YYYY-MM-DD dates"
            )
        if name == "run":
            command.add_argument("--engine", choices=list(Engine))
    return root


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("botocore").setLevel(logging.WARNING)
    try:
        settings = load_settings(args.config)
        if args.command == "bootstrap":
            result = create_store(settings, args.profile).bootstrap()
        else:
            if args.command == "run" and args.engine:
                settings = replace(settings, engine=Engine(args.engine))
            datasets = plan_datasets(
                settings, cities=args.city, tables=args.table, snapshots=args.snapshot
            )
            if args.command == "plan":
                result = {
                    "bucket": settings.bucket,
                    "region": settings.region,
                    "engine": settings.engine.value,
                    "count": len(datasets),
                    "datasets": [
                        {
                            **d.as_dict(),
                            "data_key": d.data_key(settings.prefix),
                            "manifest_key": d.manifest_key(settings.prefix),
                        }
                        for d in datasets
                    ],
                }
            else:
                store = create_store(settings, args.profile)
                if args.command == "run":
                    result = run_ingestion(datasets, settings, store)
                else:
                    store.check_bucket()
                    for dataset in datasets:
                        manifest = store.read_json(
                            dataset.manifest_key(settings.prefix)
                        )
                        if manifest is None:
                            raise IntegrityError(
                                f"Dataset has no completion manifest: {dataset.url}"
                            )
                        store.verify_complete(dataset, manifest)
                    result = {
                        "status": "complete",
                        "verified": len(datasets),
                        "bucket": settings.bucket,
                    }
        print(json.dumps(result, indent=2))
        return 1 if result.get("status") == "failed" else 0
    except (BotoCoreError, ClientError, OSError, ValueError, KeyError) as error:
        print(
            json.dumps(
                {
                    "status": "failed",
                    "error_type": type(error).__name__,
                    "error": str(error),
                }
            ),
            file=sys.stderr,
        )
        return 1
    except KeyboardInterrupt:
        print(json.dumps({"status": "interrupted"}), file=sys.stderr)
        return 130
