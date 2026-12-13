#!/usr/bin/env bash
# Proves the Airflow DAG is safe to backfill and re-run.
#   1. Backfill three days one at a time with the real DAG (land, wait, dbt, quality gate, publish).
#      Day 3's logs include late events for days 1 and 2, so the incremental models must fix
#      user-days they already built.
#   2. Run the last day a second time: re-running a day must not change anything.
#   3. Build the same three days in one dbt run from scratch.
#   4. The daily-run results must equal the one-shot build, row for row.
#
# Needs: an Airflow environment (orchestration/requirements.txt) and dbt in its own virtualenv
# (LUMEN_DBT_EXECUTABLE). Uses a small simulated lake in a temp folder, about 10 minutes.
set -euo pipefail
cd "$(dirname "$0")/.."
PROJECT_DIR="$PWD"
WORK="${WORK:-$(mktemp -d)}"
DAYS=(2026-10-01 2026-10-02 2026-10-03)

export LUMEN_PROJECT_DIR="$PROJECT_DIR"
export LUMEN_DATA_DIR="$WORK/data"
export DBT_DUCKDB_PATH="$WORK/daily_runs.duckdb"
export DBT_PROFILES_DIR="$PROJECT_DIR"
export LUMEN_TASK_RETRIES=0
export AIRFLOW_HOME="$WORK/airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PROJECT_DIR/orchestration/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__COSMOS__ENABLE_TELEMETRY=False
DBT="${LUMEN_DBT_EXECUTABLE:-dbt}"
DBT_PYTHON="$(dirname "$DBT")/python"

echo "== Simulating a small lake in $WORK (logs wait in the outbox until the DAG lands them)"
"$DBT_PYTHON" scripts/generate_data.py --users 3000
"$DBT" parse --quiet
airflow db migrate > /dev/null

echo "== Step 1: backfill ${DAYS[*]} one day at a time"
for day in "${DAYS[@]}"; do
  airflow dags test lumen_daily_pipeline "$day" > "$WORK/run_$day.log" 2>&1 \
    || { tail -50 "$WORK/run_$day.log"; exit 1; }
  echo "   $day: success"
done
cp "$DBT_DUCKDB_PATH" "$WORK/after_backfill.duckdb"

echo "== Step 2: run ${DAYS[-1]} again"
airflow dags test lumen_daily_pipeline "${DAYS[-1]}" > "$WORK/rerun.log" 2>&1 || { tail -50 "$WORK/rerun.log"; exit 1; }
"$DBT_PYTHON" orchestration/compare_builds.py "$WORK/after_backfill.duckdb" "$DBT_DUCKDB_PATH"

echo "== Step 3: build the same days in one run, from scratch"
DBT_DUCKDB_PATH="$WORK/one_shot.duckdb" "$DBT" build --quiet --exclude tag:planted \
  --vars "{ingest_through: \"${DAYS[-1]}\"}"

echo "== Step 4: daily runs must equal the one-shot build"
"$DBT_PYTHON" orchestration/compare_builds.py "$DBT_DUCKDB_PATH" "$WORK/one_shot.duckdb"
echo "Backfill check passed."
