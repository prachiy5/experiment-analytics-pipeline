"""Check a QuerySpec, run it through MetricFlow, and prove the answer with independent SQL.

Three gates, in order:
  1. The plan only uses names the semantic layer defines, and dates inside the data.
  2. MetricFlow compiles and runs it (the governed definition of each metric).
  3. The same numbers are rebuilt with hand-written SQL straight from the mart tables.
     If any value differs, the answer is withheld instead of shown.
"""
from __future__ import annotations

import csv
import io
import os
import subprocess
import tempfile
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import duckdb

from .catalog import DIMENSION_COLUMNS, PROJECT_DIR, Catalog
from .spec import QuerySpec

TOLERANCE = 1e-9


@dataclass
class Result:
    ok: bool
    problems: list[str] = field(default_factory=list)
    columns: list[str] = field(default_factory=list)
    rows: list[dict] = field(default_factory=list)


def db_path() -> str:
    return os.environ.get("DBT_DUCKDB_PATH", str(PROJECT_DIR / "lumen.duckdb"))


def data_bounds() -> tuple[date, date]:
    with duckdb.connect(db_path(), read_only=True) as con:
        return con.execute("select min(event_date), max(event_date) from core.fct_user_daily").fetchone()


def check_spec(spec: QuerySpec, catalog: Catalog, first_day: date, last_day: date) -> list[str]:
    """Gate 1: everything in the plan must exist. Returns the problems found."""
    if not spec.can_answer:
        return [f"Not answerable from the catalog: {spec.reason}"]
    problems = []
    if not spec.metrics:
        problems.append("The plan names no metric.")
    problems += [f"Unknown metric: {m}" for m in spec.metrics if m not in catalog.metrics]
    problems += [f"Unknown group-by: {g}" for g in spec.group_by if g not in catalog.group_by_options]
    if sum(g.startswith("metric_time__") for g in spec.group_by) > 1:
        problems.append("Group by at most one time grain.")
    for f in spec.filters:
        if f.dimension not in catalog.dimensions:
            problems.append(f"Unknown filter dimension: {f.dimension}")
        if not f.values:
            problems.append(f"Filter on {f.dimension} has no values.")
    for label, d in (("start_date", spec.start_date), ("end_date", spec.end_date)):
        if d is not None and not first_day <= d <= last_day:
            problems.append(f"{label} {d} is outside the data ({first_day} to {last_day}).")
    if spec.start_date and spec.end_date and spec.start_date > spec.end_date:
        problems.append("start_date is after end_date.")
    return problems


def run_metricflow(spec: QuerySpec) -> tuple[list[str], list[dict]]:
    """Gate 2: run the plan through MetricFlow's CLI and read its CSV."""
    with tempfile.TemporaryDirectory() as tmp:
        out = Path(tmp) / "result.csv"
        cmd = ["mf", "query", "--metrics", ",".join(spec.metrics), "--csv", str(out), "--quiet"]
        if spec.group_by:
            cmd += ["--group-by", ",".join(spec.group_by), "--order", ",".join(spec.group_by)]
        where = [
            "{{ Dimension('%s') }} in (%s)" % (f.dimension, ", ".join("'%s'" % v.replace("'", "''") for v in f.values))
            for f in spec.filters
        ]
        if spec.start_date:
            where.append("{{ TimeDimension('metric_time', 'day') }} >= '%s'" % spec.start_date)
        if spec.end_date:
            where.append("{{ TimeDimension('metric_time', 'day') }} <= '%s'" % spec.end_date)
        for w in where:
            cmd += ["--where", w]
        env = {**os.environ, "DBT_PROFILES_DIR": os.environ.get("DBT_PROFILES_DIR", str(PROJECT_DIR))}
        proc = subprocess.run(cmd, cwd=PROJECT_DIR, env=env, capture_output=True, text=True)
        if proc.returncode != 0 or not out.exists():
            raise RuntimeError(f"MetricFlow failed: {(proc.stderr or proc.stdout)[-800:]}")
        reader = csv.DictReader(io.StringIO(out.read_text()))
        return list(reader.fieldnames or []), list(reader)


def _measure_sql(catalog: Catalog, measure: str) -> str:
    m = catalog.measures[measure]
    if m["agg"] == "sum":
        return f"sum(d.{m['expr']})"
    if m["agg"] == "count_distinct":
        return f"count(distinct d.{m['expr']})"
    raise ValueError(f"No SQL rebuild for aggregation {m['agg']}")


def rebuild_with_sql(spec: QuerySpec, catalog: Catalog) -> list[dict]:
    """Gate 3: the same question in plain SQL on the marts, without MetricFlow."""
    keys, selects = [], []
    for g in spec.group_by:
        if g.startswith("metric_time__"):
            grain = g.split("__")[1]
            selects.append(f"date_trunc('{grain}', d.event_date) as {g}")
        else:
            alias, col = DIMENSION_COLUMNS[g]
            selects.append(f"{alias}.{col} as {g}")
        keys.append(g)
    for name in spec.metrics:
        m = catalog.metrics[name]
        if m.type == "simple":
            selects.append(f"{_measure_sql(catalog, m.measure)} as {name}")
        else:
            num = _measure_sql(catalog, catalog.metrics[m.numerator].measure)
            den = _measure_sql(catalog, catalog.metrics[m.denominator].measure)
            selects.append(f"cast({num} as double) / nullif({den}, 0) as {name}")
    where, params = [], []
    for f in spec.filters:
        alias, col = DIMENSION_COLUMNS[f.dimension]
        where.append(f"{alias}.{col} in ({', '.join('?' for _ in f.values)})")
        params += f.values
    if spec.start_date:
        where.append("d.event_date >= ?"); params.append(spec.start_date)
    if spec.end_date:
        where.append("d.event_date <= ?"); params.append(spec.end_date)
    sql = (
        "select " + ", ".join(selects)
        + " from core.fct_user_daily as d left join core.dim_users as u on u.user_id = d.user_id"
        + (" where " + " and ".join(where) if where else "")
        + (" group by " + ", ".join(keys) if keys else "")
    )
    with duckdb.connect(db_path(), read_only=True) as con:
        result = con.execute(sql, params)
        cols = [c[0] for c in result.description]
        return [dict(zip(cols, r)) for r in result.fetchall()]


def _norm_key(value) -> str:
    text = "" if value is None else str(value)
    return text[:10] if len(text) >= 10 and text[4] == "-" and text[7] == "-" else text


def _close(a, b) -> bool:
    if a in (None, "") and b in (None, ""):
        return True
    if a in (None, "") or b in (None, ""):
        return False
    a, b = float(a), float(b)
    return abs(a - b) <= TOLERANCE * max(1.0, abs(a), abs(b))


def compare(spec: QuerySpec, mf_rows: list[dict], sql_rows: list[dict]) -> list[str]:
    def index(rows):
        return {tuple(_norm_key(r.get(g)) for g in spec.group_by): r for r in rows}

    mf, sql = index(mf_rows), index(sql_rows)
    problems = []
    if mf.keys() != sql.keys():
        problems.append(
            f"Row sets differ: {len(mf.keys() - sql.keys())} only in MetricFlow, "
            f"{len(sql.keys() - mf.keys())} only in the SQL check."
        )
    for key in mf.keys() & sql.keys():
        for m in spec.metrics:
            if not _close(mf[key].get(m), sql[key].get(m)):
                problems.append(f"{m} at {key or 'total'}: MetricFlow {mf[key].get(m)} vs SQL {sql[key].get(m)}")
    return problems[:10]


def answer(spec: QuerySpec, catalog: Catalog) -> Result:
    first_day, last_day = data_bounds()
    problems = check_spec(spec, catalog, first_day, last_day)
    if problems:
        return Result(ok=False, problems=problems)
    columns, mf_rows = run_metricflow(spec)
    problems = compare(spec, mf_rows, rebuild_with_sql(spec, catalog))
    return Result(ok=not problems, problems=problems, columns=columns, rows=mf_rows if not problems else [])
