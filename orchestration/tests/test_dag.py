"""Checks that run without a scheduler: the DAG imports, has the right shape and safe settings,
and landing a partition is idempotent. Needs target/manifest.json (run `dbt parse` first)."""
import os
import sys
from pathlib import Path

import pytest

PROJECT_DIR = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_DIR / "scripts"))

from land_partition import land  # noqa: E402


@pytest.fixture(scope="module")
def dag():
    from airflow.models.dagbag import DagBag

    bag = DagBag(dag_folder=str(PROJECT_DIR / "orchestration" / "dags"), include_examples=False)
    assert bag.import_errors == {}, bag.import_errors
    return bag.dags["lumen_daily_pipeline"]


def test_dag_shape(dag):
    ids = {t.task_id for t in dag.tasks}
    assert {"land_partition", "wait_for_partition", "quality_gate", "publish_readout"} <= ids
    assert "dbt.int_events__validated.run" in ids and "dbt.fct_experiment_readout.test" in ids
    assert not any("planted" in t for t in ids)


def test_dbt_runs_after_landing_and_before_the_gate(dag):
    upstream = dag.get_task("dbt.int_events__validated.run").get_flat_relative_ids(upstream=True)
    assert {"land_partition", "wait_for_partition"} <= upstream
    gate = dag.get_task("quality_gate")
    assert all(u.startswith("dbt.") for u in gate.upstream_task_ids)
    assert dag.get_task("publish_readout").upstream_task_ids == {"quality_gate"}


def test_safe_settings(dag):
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert dag.get_task("dbt.fct_user_daily.run").vars == {"ingest_through": "{{ ds }}"}


def test_landing_is_idempotent(tmp_path):
    src = tmp_path / "outbox" / "events" / "ingest_date=2026-10-05"
    src.mkdir(parents=True)
    (src / "events_0.parquet").write_bytes(b"day five")
    assert land("2026-10-05", tmp_path) == 1
    assert land("2026-10-05", tmp_path) == 1  # second run replaces, never duplicates
    landed = tmp_path / "raw" / "events" / "ingest_date=2026-10-05"
    assert sorted(p.name for p in landed.iterdir()) == ["_SUCCESS", "events_0.parquet"]
    assert not any((tmp_path / "raw" / "events").glob("*.new"))


def test_missing_delivery_fails_loudly(tmp_path):
    with pytest.raises(FileNotFoundError):
        land("2026-10-06", tmp_path)
