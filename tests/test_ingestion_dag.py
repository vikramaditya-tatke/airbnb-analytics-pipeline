"""Verify real Airflow task dependencies without AWS or scheduler side effects."""

from pathlib import Path

from airflow.models import DagBag


def test_airbnb_dag_discovers_maps_and_verifies():
    root = Path(__file__).resolve().parents[1]
    bag = DagBag(dag_folder=str(root / "dags"), include_examples=False)
    assert not bag.import_errors
    dag = bag.dags["airbnb_bronze_ingestion"]
    assert set(dag.task_ids) == {"discover", "ingest", "verify"}
    assert dag.get_task("discover").downstream_task_ids == {"ingest"}
    assert dag.get_task("ingest").downstream_task_ids == {"verify"}
    assert dag.get_task("ingest").max_active_tis_per_dag == 2
    assert dag.max_active_runs == 1
    assert dag.catchup is False
