"""Compile tracking_plan/events.yml into the two seed files the pipeline validates against.

    python scripts/compile_tracking_plan.py          # write seeds
    python scripts/compile_tracking_plan.py --check  # fail if the seeds are out of date (used in CI)

The YAML is the human-friendly standard; the seeds are what SQL can join to.
"""
import argparse
import csv
import io
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
PLAN = ROOT / "tracking_plan" / "events.yml"
EVENTS_SEED = ROOT / "seeds" / "tracking_plan_events.csv"
PROPS_SEED = ROOT / "seeds" / "tracking_plan_properties.csv"

VALID_TYPES = {"string", "integer", "number", "boolean"}


def render(rows, header):
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(header)
    writer.writerows(rows)
    return buf.getvalue()


def compile_plan():
    plan = yaml.safe_load(PLAN.read_text())
    events, props, errors = [], [], []
    seen = set()
    for event in plan["events"]:
        name = event["name"]
        if name in seen:
            errors.append(f"duplicate event {name}")
        seen.add(name)
        if name != name.lower() or " " in name:
            errors.append(f"event name {name!r} must be snake_case")
        events.append([name, event["owner"], plan["version"]])
        for prop in event.get("properties", []):
            if prop["type"] not in VALID_TYPES:
                errors.append(f"{name}.{prop['name']}: unknown type {prop['type']}")
            props.append([name, prop["name"], prop["type"], str(bool(prop["required"])).lower()])
    if errors:
        sys.exit("Tracking plan errors:\n  " + "\n  ".join(errors))
    return (
        render(events, ["event_name", "owner", "plan_version"]),
        render(props, ["event_name", "property_name", "property_type", "is_required"]),
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true", help="fail if seeds differ from the YAML")
    args = parser.parse_args()
    events_csv, props_csv = compile_plan()
    if args.check:
        stale = [p.name for p, text in [(EVENTS_SEED, events_csv), (PROPS_SEED, props_csv)]
                 if not p.exists() or p.read_text() != text]
        if stale:
            sys.exit(f"Seeds are out of date: {', '.join(stale)}. Run python scripts/compile_tracking_plan.py")
        print("Tracking plan seeds are up to date.")
        return
    EVENTS_SEED.write_text(events_csv)
    PROPS_SEED.write_text(props_csv)
    print(f"Wrote {EVENTS_SEED.name} and {PROPS_SEED.name}")


if __name__ == "__main__":
    main()
