"""Fail when a model or one of its columns has no description.

Compares the columns each model really has in the warehouse with the columns documented in its
YAML, using dbt's manifest (target/manifest.json, from `dbt parse`). Run after `dbt build`.

    python scripts/check_docs_coverage.py
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]


def undocumented() -> dict[str, list[str]]:
    manifest = json.loads((ROOT / "target" / "manifest.json").read_text())
    db = os.environ.get("DBT_DUCKDB_PATH", str(ROOT / "lumen.duckdb"))
    gaps: dict[str, list[str]] = {}
    with duckdb.connect(db, read_only=True) as con:
        for node in manifest["nodes"].values():
            if node["resource_type"] != "model" or node["package_name"] != manifest["metadata"]["project_name"]:
                continue
            actual = [
                r[0] for r in con.execute(
                    "select column_name from information_schema.columns "
                    "where table_schema = ? and table_name = ? order by ordinal_position",
                    [node["schema"], node["alias"]],
                ).fetchall()
            ]
            documented = {c.lower() for c, meta in node["columns"].items() if meta.get("description", "").strip()}
            missing = [c for c in actual if c.lower() not in documented]
            if not node.get("description", "").strip():
                missing.insert(0, "(model description)")
            if not actual:
                missing.insert(0, "(not built: run dbt build first)")
            if missing:
                gaps[node["name"]] = missing
    return gaps


def main() -> int:
    gaps = undocumented()
    if not gaps:
        print("Every model and column is documented.")
        return 0
    for model, cols in sorted(gaps.items()):
        print(f"{model}: {', '.join(cols)}")
    print(f"\n{sum(len(c) for c in gaps.values())} undocumented item(s) in {len(gaps)} model(s). "
          "Draft them with `python -m assistant.draft_docs`, review, then add them to the YAML.")
    return 1


if __name__ == "__main__":
    sys.exit(main())
