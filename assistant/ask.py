"""Ask a product question in plain English and get a checked answer.

    python -m assistant.ask "What was the save rate by platform last week?"
    python -m assistant.ask --spec my_plan.json      # skip the language model, run a plan you wrote

The answer is printed only when MetricFlow and the independent SQL check agree on every number.
"""
from __future__ import annotations

import argparse
import json
import sys

from .catalog import load_catalog
from .spec import QuerySpec
from .verifier import answer, data_bounds


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("question", nargs="?")
    parser.add_argument("--spec", help="path to a QuerySpec JSON file, instead of a question")
    args = parser.parse_args()
    catalog = load_catalog()

    if args.spec:
        with open(args.spec) as f:
            spec = QuerySpec.model_validate(json.load(f))
    elif args.question:
        from .planner import plan  # needs the anthropic package and credentials

        first_day, last_day = data_bounds()
        spec = plan(args.question, catalog, first_day, last_day)
    else:
        parser.error("give a question or --spec")

    print("Plan:", spec.model_dump_json(exclude_defaults=True))
    result = answer(spec, catalog)
    if not result.ok:
        print("No answer. The plan did not pass the checks:")
        for p in result.problems:
            print(" -", p)
        return 1
    print(f"Verified: MetricFlow and the SQL rebuild agree on all {len(result.rows)} row(s).")
    print(" | ".join(result.columns))
    for row in result.rows[:50]:
        print(" | ".join(str(row[c]) for c in result.columns))
    return 0


if __name__ == "__main__":
    sys.exit(main())
