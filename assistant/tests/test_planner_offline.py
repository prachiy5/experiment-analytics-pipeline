"""The planner's request and response handling, with a stand-in client. No API calls."""
import json
from datetime import date
from types import SimpleNamespace

import pytest

from assistant.catalog import load_catalog
from assistant.planner import MODEL, PlannerError, plan


class FakeClient:
    def __init__(self, text=None, stop_reason="end_turn"):
        self.calls = []
        content = [SimpleNamespace(type="text", text=text)] if text is not None else []
        self.response = SimpleNamespace(stop_reason=stop_reason, content=content)
        self.beta = SimpleNamespace(messages=SimpleNamespace(create=self._create))

    def _create(self, **kwargs):
        self.calls.append(kwargs)
        return self.response


PLAN = {"can_answer": True, "reason": "saves by platform", "metrics": ["saves"],
        "group_by": ["user_day__platform"], "filters": [], "start_date": None, "end_date": None}


def test_plan_is_parsed_and_catalog_is_in_the_prompt():
    client = FakeClient(json.dumps(PLAN))
    spec = plan("saves by platform", load_catalog(), date(2026, 10, 1), date(2026, 11, 11), client=client)
    assert spec.metrics == ["saves"]
    call = client.calls[0]
    assert call["model"] == MODEL
    assert "save_rate" in call["system"] and "2026-10-01" in call["system"]
    assert call["output_config"]["format"]["type"] == "json_schema"


@pytest.mark.parametrize("stop_reason", ["refusal", "max_tokens"])
def test_unfinished_responses_raise(stop_reason):
    client = FakeClient(json.dumps(PLAN), stop_reason=stop_reason)
    with pytest.raises(PlannerError):
        plan("q", load_catalog(), date(2026, 10, 1), date(2026, 11, 11), client=client)


def test_extra_fields_are_rejected():
    client = FakeClient(json.dumps({**PLAN, "sql": "drop table users"}))
    with pytest.raises(Exception):
        plan("q", load_catalog(), date(2026, 10, 1), date(2026, 11, 11), client=client)
