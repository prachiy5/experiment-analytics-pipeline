"""Measure what partition pruning buys on the raw event lake.

Runs the same one-day question two ways against data/raw/events:
  1. filtered on the hive partition column (ingest_date), so DuckDB opens one folder
  2. filtered on a timestamp inside the files (server_ts), so DuckDB has to open every file

Usage: python scripts/benchmark_partition_pruning.py [--day 2026-11-01] [--runs 5]
"""
import argparse
import statistics
import time

import duckdb

GLOB = "data/raw/events/*/*.parquet"


def timed(con, sql, runs):
    times = []
    for _ in range(runs):
        start = time.perf_counter()
        result = con.execute(sql).fetchall()
        times.append(time.perf_counter() - start)
    return statistics.median(times), result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--day", default="2026-11-01")
    parser.add_argument("--runs", type=int, default=5)
    args = parser.parse_args()

    con = duckdb.connect()
    source = f"read_parquet('{GLOB}', hive_partitioning = true, hive_types = {{'ingest_date': date}})"
    question = "count(*) as events, count(distinct user_id) as users, count(*) filter (where event_name = 'save') as saves"

    pruned_sql = f"select {question} from {source} where ingest_date = date '{args.day}'"
    scan_sql = (
        f"select {question} from {source} "
        f"where server_ts >= timestamp '{args.day}' and server_ts < timestamp '{args.day}' + interval 1 day"
    )

    total_files = con.execute(f"select count(*) from glob('{GLOB}')").fetchone()[0]
    day_files = con.execute(f"select count(*) from glob('data/raw/events/ingest_date={args.day}/*.parquet')").fetchone()[0]

    pruned_s, pruned_rows = timed(con, pruned_sql, args.runs)
    scan_s, scan_rows = timed(con, scan_sql, args.runs)
    assert pruned_rows == scan_rows, (pruned_rows, scan_rows)

    print(f"Day {args.day}: {pruned_rows[0][0]:,} events, {pruned_rows[0][1]:,} users")
    print(f"Files read  pruned: {day_files} of {total_files}   full scan: {total_files} of {total_files}")
    print(f"Median time pruned: {pruned_s * 1000:,.0f} ms   full scan: {scan_s * 1000:,.0f} ms   "
          f"({scan_s / pruned_s:.1f}x faster with pruning, same answer)")


if __name__ == "__main__":
    main()
