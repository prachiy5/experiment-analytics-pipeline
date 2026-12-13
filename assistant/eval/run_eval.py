"""Score the planner against the gold set.

    python -m assistant.eval.run_eval

Calls Claude once per question, so it needs credentials (`ant auth login`, or ANTHROPIC_API_KEY)
and costs a little money. A question counts as correct when the plan has the same metrics,
group-bys, filters, dates and answerability as the gold plan (order ignored), and it also passes
the verifier's name checks. Writes eval/results.csv.
"""
from __future__ import annotations

import csv
from datetime import date
from pathlib import Path

import yaml

from ..catalog import load_catalog
from ..planner import PlannerError, plan
from ..spec import QuerySpec
from ..verifier import check_spec, data_bounds

HERE = Path(__file__).parent


def normalize(spec: QuerySpec) -> tuple:
    if not spec.can_answer:
        return (False,)
    filters = tuple(sorted((f.dimension, tuple(sorted(v.lower() for v in f.values))) for f in spec.filters))
    return (True, tuple(sorted(spec.metrics)), tuple(sorted(spec.group_by)), filters, spec.start_date, spec.end_date)


def gold_spec(item: dict) -> QuerySpec:
    return QuerySpec(
        can_answer=item.get("can_answer", True), reason="gold",
        metrics=item.get("metrics", []), group_by=item.get("group_by", []),
        filters=item.get("filters", []), start_date=item.get("start_date"), end_date=item.get("end_date"),
    )


def main() -> None:
    catalog = load_catalog()
    first_day, last_day = data_bounds()
    gold = yaml.safe_load((HERE / "gold_questions.yml").read_text())
    rows, correct = [], 0
    for item in gold:
        expected = gold_spec(item)
        try:
            got = plan(item["question"], catalog, first_day, last_day, today=date(2026, 11, 11))
            problems = check_spec(got, catalog, first_day, last_day) if got.can_answer else []
            ok = normalize(got) == normalize(expected) and not problems
            detail = got.model_dump_json(exclude_defaults=True)
        except PlannerError as e:
            ok, detail = False, str(e)
        correct += ok
        rows.append({"question": item["question"], "correct": ok, "plan": detail})
        print(("PASS " if ok else "FAIL ") + item["question"])
    with (HERE / "results.csv").open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["question", "correct", "plan"])
        writer.writeheader()
        writer.writerows(rows)
    print(f"{correct} of {len(gold)} plans match the gold set.")


if __name__ == "__main__":
    main()
