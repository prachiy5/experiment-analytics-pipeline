"""Tests for the checks between the language model and the warehouse. No API calls.

Needs a built warehouse (dbt build) at DBT_DUCKDB_PATH.
"""
from datetime import date

import pytest
import yaml

from assistant.catalog import load_catalog
from assistant.eval.run_eval import HERE, gold_spec
from assistant.spec import QuerySpec
from assistant.verifier import answer, check_spec, compare, data_bounds

CATALOG = load_catalog()


def spec(**kw) -> QuerySpec:
    return QuerySpec(can_answer=True, reason="test", **kw)


@pytest.fixture(scope="module")
def bounds():
    return data_bounds()


def test_catalog_matches_semantic_layer():
    assert {"saves", "save_rate", "active_users", "click_through_rate"} <= set(CATALOG.metrics)
    assert CATALOG.metrics["save_rate"].type == "ratio"


@pytest.mark.parametrize(
    "bad, expected",
    [
        (spec(metrics=["revenue"]), "Unknown metric: revenue"),
        (spec(metrics=["saves"], group_by=["user__email"]), "Unknown group-by: user__email"),
        (spec(metrics=["saves"], filters=[{"dimension": "platform", "values": ["ios"]}]), "Unknown filter dimension"),
        (spec(metrics=["saves"], start_date=date(2025, 1, 1)), "outside the data"),
        (spec(metrics=["saves"], group_by=["metric_time__day", "metric_time__week"]), "at most one time grain"),
        (spec(metrics=[]), "names no metric"),
        (QuerySpec(can_answer=False, reason="no revenue metric"), "Not answerable"),
    ],
)
def test_bad_plans_are_rejected_before_running(bad, expected, bounds):
    problems = check_spec(bad, CATALOG, *bounds)
    assert any(expected in p for p in problems), problems


def test_every_gold_plan_passes_the_name_checks(bounds):
    for item in yaml.safe_load((HERE / "gold_questions.yml").read_text()):
        gold = gold_spec(item)
        if gold.can_answer:
            assert check_spec(gold, CATALOG, *bounds) == [], item["question"]


@pytest.mark.parametrize(
    "plan",
    [
        spec(metrics=["saves", "save_rate"], group_by=["user_day__platform"]),
        spec(metrics=["active_users", "saves_per_active_user"], group_by=["metric_time__week"]),
        spec(metrics=["click_through_rate"], group_by=["user__country"],
             filters=[{"dimension": "user_day__platform", "values": ["android"]}],
             start_date=date(2026, 10, 15), end_date=date(2026, 10, 31)),
    ],
)
def test_metricflow_and_sql_rebuild_agree(plan):
    result = answer(plan, CATALOG)
    assert result.ok, result.problems
    assert result.rows


def test_a_wrong_number_is_caught():
    plan = spec(metrics=["saves"], group_by=["user_day__platform"])
    mf_rows = [{"user_day__platform": "ios", "saves": "100"}]
    sql_rows = [{"user_day__platform": "ios", "saves": 101}]
    assert compare(plan, mf_rows, sql_rows)
    assert not compare(plan, mf_rows, [{"user_day__platform": "ios", "saves": 100}])
