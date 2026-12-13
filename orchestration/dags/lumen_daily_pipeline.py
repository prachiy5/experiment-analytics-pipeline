"""Daily pipeline for the Lumen product analytics lake.

One run per ingest date ({{ ds }}):

    land_partition -> wait_for_partition -> dbt (one Airflow task per model, tests after each)
                   -> quality_gate -> publish_readout

* dbt runs through Astronomer Cosmos, so every model and its tests show up as their own task with
  their own retries and logs, in the order of the dbt DAG.
* Every step is idempotent: landing swaps the partition in whole, the incremental models replace
  whole ingest_date partitions (delete+insert), and the readout file is overwritten. Re-running or
  backfilling a day gives the same result, which `orchestration/prove_backfill.sh` checks.
* The quality gate fails the run, without retrying, when the day's data looks wrong and no known
  incident explains it, so a bad day never reaches the published readout.

Settings come from environment variables so the same file runs locally, in CI and on a server:
  LUMEN_PROJECT_DIR   dbt project folder (default: two folders up from this file)
  LUMEN_DATA_DIR      lake folder (default: <project>/data)
  DBT_DUCKDB_PATH     DuckDB file dbt writes (default: <project>/lumen.duckdb)
  LUMEN_DBT_EXECUTABLE dbt binary, often in its own virtualenv (default: dbt on PATH)
  LUMEN_TASK_RETRIES  retries per task (default 2; the tests set 0 so a failure shows at once)
"""
from __future__ import annotations

import csv
import os
import shutil
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow.exceptions import AirflowFailException
from airflow.sdk import dag, task
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import LoadMode, TestBehavior

PROJECT_DIR = Path(os.environ.get("LUMEN_PROJECT_DIR", Path(__file__).resolve().parents[2]))
DATA_DIR = Path(os.environ.get("LUMEN_DATA_DIR", PROJECT_DIR / "data"))
DUCKDB_PATH = Path(os.environ.get("DBT_DUCKDB_PATH", PROJECT_DIR / "lumen.duckdb"))
DBT_EXECUTABLE = os.environ.get("LUMEN_DBT_EXECUTABLE") or shutil.which("dbt") or "dbt"
REPORTS_DIR = Path(os.environ.get("LUMEN_REPORTS_DIR", DATA_DIR / "reports"))

sys.path.insert(0, str(PROJECT_DIR / "scripts"))
from land_partition import land  # noqa: E402

# Variables every dbt command gets. ingest_through limits dbt to partitions landed so far, so a
# backfill of an old day sees exactly what a live run on that day would have seen.
DBT_ENV = {
    "LUMEN_DATA_DIR": str(DATA_DIR),
    "DBT_DUCKDB_PATH": str(DUCKDB_PATH),
    "DBT_PROFILES_DIR": str(PROJECT_DIR),
}


@dag(
    dag_id="lumen_daily_pipeline",
    description="Land the day's event logs, build and test the dbt models, gate on data quality, publish the experiment readout",
    schedule="@daily",
    start_date=datetime(2026, 10, 1),
    end_date=datetime(2026, 11, 15),
    catchup=False,  # backfill on purpose with `airflow backfill create`, not by accident
    max_active_runs=1,
    # DuckDB allows one writer at a time. On Snowflake or BigQuery you would drop this limit.
    max_active_tasks=1,
    default_args={
        "owner": "analytics-engineering",
        "retries": int(os.environ.get("LUMEN_TASK_RETRIES", 2)),
        "retry_delay": timedelta(minutes=5),
        "retry_exponential_backoff": True,
    },
    tags=["dbt", "experiments", "data-quality"],
    doc_md=__doc__,
)
def lumen_daily_pipeline():
    @task
    def land_partition(ds: str | None = None) -> int:
        """Stand-in for the upstream log shipper: lands {{ ds }}'s logs in the raw lake."""
        return land(ds, DATA_DIR)

    @task.sensor(poke_interval=60, timeout=6 * 60 * 60, mode="reschedule")
    def wait_for_partition(ds: str | None = None) -> bool:
        """Wait until the partition is complete (its _SUCCESS marker exists)."""
        return (DATA_DIR / "raw" / "events" / f"ingest_date={ds}" / "_SUCCESS").exists()

    dbt_build = DbtTaskGroup(
        group_id="dbt",
        # Read the DAG shape from dbt's manifest (written by `dbt parse` at deploy time) so the
        # scheduler never runs dbt just to parse this file.
        project_config=ProjectConfig(
            dbt_project_path=PROJECT_DIR,
            manifest_path=PROJECT_DIR / "target" / "manifest.json",
            env_vars=DBT_ENV,
        ),
        profile_config=ProfileConfig(
            profile_name="experiment_analytics",
            target_name="dev",
            profiles_yml_filepath=PROJECT_DIR / "profiles.yml",
        ),
        execution_config=ExecutionConfig(dbt_executable_path=DBT_EXECUTABLE),
        render_config=RenderConfig(
            load_method=LoadMode.DBT_MANIFEST,
            test_behavior=TestBehavior.AFTER_EACH,
            # Tests that join several models (e.g. "every raw event is accounted for") get their
            # own task that waits for all of those models.
            should_detach_multiple_parents_tests=True,
            # The planted tests check the simulator's known answers on the full history, so they
            # only make sense in CI on the finished dataset, not on a single day.
            exclude=["tag:planted"],
        ),
        operator_args={
            "vars": {"ingest_through": "{{ ds }}"},
            "install_deps": False,
        },
    )

    @task
    def quality_gate(ds: str | None = None) -> dict:
        """Stop the run if the day's data quality is off and no known incident explains it."""
        import duckdb

        with duckdb.connect(str(DUCKDB_PATH), read_only=True) as con:
            row = con.execute(
                """
                select raw_events, quarantined_events, quarantine_rate, top_quarantine_reason,
                       incident_id, needs_attention
                from audit.audit_pipeline_health_daily
                where ingest_date = ?
                """,
                [ds],
            ).fetchone()
        if row is None:
            raise AirflowFailException(f"No health row for {ds}: the partition was not processed")
        raw, quarantined, rate, reason, incident, needs_attention = row
        summary = {
            "ingest_date": ds, "raw_events": raw, "quarantined_events": quarantined,
            "quarantine_rate": rate, "top_quarantine_reason": reason, "incident_id": incident,
        }
        if needs_attention:
            # AirflowFailException skips the retries: more retries will not fix bad data.
            raise AirflowFailException(f"Data quality check failed for {ds}: {summary}")
        return summary

    @task
    def publish_readout(ds: str | None = None) -> str:
        """Write the experiment readout as of {{ ds }}. Overwrites, so re-runs are safe."""
        import duckdb

        out_dir = REPORTS_DIR / ds
        out_dir.mkdir(parents=True, exist_ok=True)
        with duckdb.connect(str(DUCKDB_PATH), read_only=True) as con:
            result = con.execute(
                "select * from experiments.fct_experiment_readout order by experiment_id, metric_role, metric_name"
            )
            columns = [c[0] for c in result.description]
            rows = result.fetchall()
        path = out_dir / "experiment_readout.csv"
        with path.open("w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(columns)
            writer.writerows(rows)
        return str(path)

    landed = land_partition()
    ready = wait_for_partition()
    gate = quality_gate()
    landed >> ready >> dbt_build >> gate >> publish_readout()


lumen_daily_pipeline()
