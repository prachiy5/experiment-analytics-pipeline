#!/usr/bin/env bash
# Proves the partition-incremental models handle late-arriving data correctly.
#   1. Build with only the partitions that had landed by Oct 31.
#   2. Build again with every partition: only the new partitions are read, and the late events in
#      them update user-days that were already built.
#   3. The incremental result must equal a full rebuild.
set -euo pipefail
cd "$(dirname "$0")/.."
export DBT_PROFILES_DIR="${DBT_PROFILES_DIR:-.}"
export DBT_DUCKDB_PATH="${DBT_DUCKDB_PATH:-lumen_incremental_check.duckdb}"
rm -f "$DBT_DUCKDB_PATH"

echo "== Step 1: build with partitions up to 2026-10-31"
dbt build --quiet --exclude test_type:singular --vars '{ingest_through: "2026-10-31"}'

echo "== Step 2: incremental run with every partition"
dbt run --quiet --select int_events__validated+ fct_user_daily

echo "== Step 3: incremental result must equal a full rebuild"
dbt test --select assert_incremental_user_daily_matches_full_rebuild assert_every_raw_event_is_accounted_for

rm -f "$DBT_DUCKDB_PATH"
echo "Incremental check passed."
