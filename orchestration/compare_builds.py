"""Check that two DuckDB builds of the pipeline hold the same results.

Usage: python orchestration/compare_builds.py DAILY_RUNS.duckdb ONE_SHOT.duckdb
Exits 1 and prints the differences if any table differs.
"""
import sys

import duckdb

TABLES = {
    "core.fct_user_daily": "user_id, event_date, platform, events, sessions, app_opens, impressions, clicks, saves, hides, searches, follows",
    "audit.audit_pipeline_health_daily": "ingest_date, raw_events, quarantined_events, duplicate_events, late_events, bot_events, clean_events, top_quarantine_reason, incident_id, needs_attention",
    "intermediate.int_events__validated": "event_id, ingest_date, quarantine_reason",
}


def main(a: str, b: str) -> int:
    con = duckdb.connect()
    con.execute(f"attach '{a}' as a (read_only)")
    con.execute(f"attach '{b}' as b (read_only)")
    failed = False
    for table, cols in TABLES.items():
        only_a = con.execute(f"select count(*) from (select {cols} from a.{table} except all select {cols} from b.{table})").fetchone()[0]
        only_b = con.execute(f"select count(*) from (select {cols} from b.{table} except all select {cols} from a.{table})").fetchone()[0]
        rows = con.execute(f"select count(*) from a.{table}").fetchone()[0]
        status = "same" if only_a == only_b == 0 else "DIFFERENT"
        failed |= status != "same"
        print(f"{table:40s} {rows:>10,} rows   {status}  (only in first: {only_a}, only in second: {only_b})")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:3]))
