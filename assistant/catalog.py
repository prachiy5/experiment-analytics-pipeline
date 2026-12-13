"""What the assistant is allowed to ask for: read straight from the dbt semantic layer.

The catalog is the contract between the language model and the warehouse. The model may only
pick metric and dimension names that exist here, so it cannot invent a metric or a column.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import yaml

PROJECT_DIR = Path(__file__).resolve().parents[1]
SEMANTIC_YML = PROJECT_DIR / "models" / "semantic" / "_semantic_models.yml"

TIME_GRAINS = ("day", "week", "month")

# Where each dimension lives, so the verifier can rebuild any answer in plain SQL.
# MetricFlow name -> (table alias, column)
DIMENSION_COLUMNS = {
    "user_day__platform": ("d", "platform"),
    "user__country": ("u", "country"),
    "user__primary_platform": ("u", "primary_platform"),
}


@dataclass(frozen=True)
class Metric:
    name: str
    label: str
    description: str
    type: str  # simple or ratio
    measure: str | None = None
    numerator: str | None = None
    denominator: str | None = None


@dataclass
class Catalog:
    metrics: dict[str, Metric]
    measures: dict[str, dict]  # measure name -> {"agg": ..., "expr": ...}
    dimensions: tuple[str, ...] = field(default_factory=tuple)

    @property
    def group_by_options(self) -> tuple[str, ...]:
        return tuple(f"metric_time__{g}" for g in TIME_GRAINS) + self.dimensions

    def describe(self) -> str:
        """Plain-text menu given to the language model."""
        lines = ["Metrics:"]
        for m in self.metrics.values():
            lines.append(f"- {m.name}: {m.label}. {m.description}".rstrip())
        lines.append("Dimensions you can group or filter by:")
        lines += [f"- {d}" for d in self.dimensions]
        lines.append("Time grains: " + ", ".join(f"metric_time__{g}" for g in TIME_GRAINS))
        return "\n".join(lines)


def load_catalog(path: Path = SEMANTIC_YML) -> Catalog:
    spec = yaml.safe_load(path.read_text())
    measures = {}
    for sm in spec["semantic_models"]:
        for m in sm.get("measures", []):
            measures[m["name"]] = {"agg": m["agg"], "expr": m.get("expr", m["name"])}
    metrics = {}
    for m in spec["metrics"]:
        params = m.get("type_params", {})
        metrics[m["name"]] = Metric(
            name=m["name"],
            label=m.get("label", m["name"]),
            description=(m.get("description") or "").strip(),
            type=m["type"],
            measure=params.get("measure"),
            numerator=params.get("numerator"),
            denominator=params.get("denominator"),
        )
    return Catalog(metrics=metrics, measures=measures, dimensions=tuple(DIMENSION_COLUMNS))
