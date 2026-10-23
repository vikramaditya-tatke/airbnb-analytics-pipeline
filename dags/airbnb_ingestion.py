"""Manual bronze ingestion with discovery, mapped ingestion, and verification.

Set AIRBNB_INGESTION_CONFIG to a TOML config available on every worker.
Supply an AWS role or valid AWS_PROFILE to the task environment. Bucket
bootstrap is an explicit operator step, never an automatic task side effect.
"""

from datetime import timedelta

from airflow.sdk import Param, dag, task
from pendulum import datetime


@dag(
    dag_id="airbnb_bronze_ingestion",
    schedule=None,
    start_date=datetime(2026, 10, 23, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "airbnb", "retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["airbnb", "bronze", "ingestion"],
    params={
        "cities": Param(["albany"], type="array", items={"type": "string"}),
        "tables": Param(
            ["listings", "calendar", "reviews"],
            type="array",
            items={"type": "string", "enum": ["listings", "calendar", "reviews"]},
        ),
    },
    doc_md=__doc__,
)
def airbnb_bronze_ingestion():
    @task
    def discover(params: dict) -> list[dict]:
        import os
        from pathlib import Path

        from airbnb_pipeline.config import DEFAULT_CONFIG, load_settings, plan_datasets

        settings = load_settings(
            Path(os.environ.get("AIRBNB_INGESTION_CONFIG", DEFAULT_CONFIG))
        )
        return [
            d.as_dict()
            for d in plan_datasets(
                settings, cities=params["cities"], tables=params["tables"]
            )
        ]

    @task(max_active_tis_per_dag=2)
    def ingest(dataset: dict) -> dict:
        import os
        from pathlib import Path

        import httpx

        from airbnb_pipeline.config import DEFAULT_CONFIG, load_settings
        from airbnb_pipeline.ingestion import ingest_one
        from airbnb_pipeline.models import Dataset
        from airbnb_pipeline.storage import create_store

        settings = load_settings(
            Path(os.environ.get("AIRBNB_INGESTION_CONFIG", DEFAULT_CONFIG))
        )
        store = create_store(settings)
        store.check_bucket()
        with httpx.Client(
            timeout=httpx.Timeout(settings.http_timeout, connect=10),
            follow_redirects=False,
            headers={
                "Accept-Encoding": "identity",
                "User-Agent": "airbnb-analytics-pipeline/0.2.0",
            },
        ) as client:
            return ingest_one(Dataset.from_url(dataset["url"]), settings, store, client)

    @task
    def verify(results) -> dict:
        import os
        from pathlib import Path

        from airbnb_pipeline.config import DEFAULT_CONFIG, load_settings
        from airbnb_pipeline.models import Dataset, IntegrityError
        from airbnb_pipeline.storage import create_store

        settings = load_settings(
            Path(os.environ.get("AIRBNB_INGESTION_CONFIG", DEFAULT_CONFIG))
        )
        store = create_store(settings)
        count = 0
        for result in results:
            dataset = Dataset.from_url(result["dataset"]["url"])
            manifest = store.read_json(dataset.manifest_key(settings.prefix))
            if manifest is None:
                raise IntegrityError(f"Missing completion manifest: {dataset.url}")
            store.verify_complete(dataset, manifest)
            count += 1
        return {"status": "complete", "verified": count, "bucket": settings.bucket}

    verify(ingest.expand(dataset=discover()))


airbnb_bronze_ingestion()
