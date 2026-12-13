"""Turn a plain-English question into a QuerySpec with Claude.

The model only plans. It never writes SQL and never sees data: it picks metric and dimension names
from the catalog, and the verifier checks and runs that plan. Credentials come from the environment
(`ant auth login`, or ANTHROPIC_API_KEY); without them the rest of the assistant still works from
hand-written specs.
"""
from __future__ import annotations

import json
from datetime import date

import anthropic

from .catalog import Catalog
from .spec import QUERY_SPEC_SCHEMA, QuerySpec

MODEL = "claude-opus-5-5"

SYSTEM = """You turn product analytics questions about Lumen, a visual discovery app, into a query plan.

Use only metric and dimension names from the catalog below, spelled exactly. If no metric in the
catalog answers the question, set can_answer to false and say what is missing in reason. Do not
guess a close metric: a refusal is better than a wrong number. Questions about experiments,
revenue, retention or anything else not in the catalog cannot be answered here.

Dates: the data covers {first_day} to {last_day}. Use start_date and end_date (inclusive, YYYY-MM-DD)
only when the question names a period; resolve relative dates against {today}. Use metric_time__day,
__week or __month in group_by when the question asks for a trend over time. Filter values are
lower-case platform names (ios, android, web) or upper-case two-letter country codes (US, BR, GB, ...).

{catalog}"""


class PlannerError(RuntimeError):
    pass


def plan(question: str, catalog: Catalog, first_day: date, last_day: date,
         today: date | None = None, client: anthropic.Anthropic | None = None) -> QuerySpec:
    client = client or anthropic.Anthropic()
    system = SYSTEM.format(
        first_day=first_day, last_day=last_day, today=today or last_day, catalog=catalog.describe()
    )
    response = client.beta.messages.create(
        model=MODEL,
        max_tokens=16000,
        system=system,
        messages=[{"role": "user", "content": question}],
        output_config={
            "effort": "medium",
            "format": {"type": "json_schema", "schema": QUERY_SPEC_SCHEMA},
        },
        # If the model declines on a safety policy, the API retries on a fallback model.
        betas=["server-side-fallback-2026-07-01"],
        fallbacks="default",
    )
    if response.stop_reason == "refusal":
        raise PlannerError("The model declined to plan this question.")
    if response.stop_reason == "max_tokens":
        raise PlannerError("The plan was cut off before it finished.")
    text = next((b.text for b in response.content if b.type == "text"), None)
    if text is None:
        raise PlannerError("The model returned no plan.")
    return QuerySpec.model_validate(json.loads(text))
