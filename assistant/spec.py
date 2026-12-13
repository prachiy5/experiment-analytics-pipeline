"""The structured question the language model must produce. Nothing else reaches the warehouse."""
from __future__ import annotations

from datetime import date

from pydantic import BaseModel, ConfigDict, Field


class Filter(BaseModel):
    model_config = ConfigDict(extra="forbid")
    dimension: str = Field(description="A dimension name from the catalog")
    values: list[str] = Field(description="Keep rows whose dimension is one of these values")


class QuerySpec(BaseModel):
    model_config = ConfigDict(extra="forbid")
    can_answer: bool = Field(description="False when the catalog has no metric that answers the question")
    reason: str = Field(description="One sentence: how the spec answers the question, or why it can't")
    metrics: list[str] = Field(default_factory=list)
    group_by: list[str] = Field(default_factory=list)
    filters: list[Filter] = Field(default_factory=list)
    start_date: date | None = None
    end_date: date | None = None


# JSON schema for structured outputs. Written out by hand so every object is closed
# (additionalProperties false) and every field is listed as required, as strict decoding needs.
NULLABLE_DATE = {"anyOf": [{"type": "string", "format": "date"}, {"type": "null"}]}
QUERY_SPEC_SCHEMA = {
    "type": "object",
    "properties": {
        "can_answer": {"type": "boolean"},
        "reason": {"type": "string"},
        "metrics": {"type": "array", "items": {"type": "string"}},
        "group_by": {"type": "array", "items": {"type": "string"}},
        "filters": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "dimension": {"type": "string"},
                    "values": {"type": "array", "items": {"type": "string"}},
                },
                "required": ["dimension", "values"],
                "additionalProperties": False,
            },
        },
        "start_date": NULLABLE_DATE,
        "end_date": NULLABLE_DATE,
    },
    "required": ["can_answer", "reason", "metrics", "group_by", "filters", "start_date", "end_date"],
    "additionalProperties": False,
}
