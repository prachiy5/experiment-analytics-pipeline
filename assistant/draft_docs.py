"""Draft descriptions for undocumented dbt columns with Claude, for a person to review.

    python -m assistant.draft_docs              # every model with gaps
    python -m assistant.draft_docs fct_user_daily

Reads the model's compiled SQL and the descriptions that already exist, asks Claude for the missing
ones, and writes them to docs_drafts/<model>.yml. It never edits the real YAML: an analyst checks
each draft against the SQL and copies over what is right. Needs credentials (`ant auth login`, or
ANTHROPIC_API_KEY).
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import anthropic
import yaml

from .catalog import PROJECT_DIR
from .planner import MODEL

sys.path.insert(0, str(PROJECT_DIR / "scripts"))
from check_docs_coverage import undocumented  # noqa: E402

SCHEMA = {
    "type": "object",
    "properties": {
        "columns": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "name": {"type": "string"},
                    "description": {"type": "string"},
                    "confidence": {"type": "string", "enum": ["high", "medium", "low"]},
                },
                "required": ["name", "description", "confidence"],
                "additionalProperties": False,
            },
        }
    },
    "required": ["columns"],
    "additionalProperties": False,
}

PROMPT = """Write a one-sentence description for each listed column of the dbt model `{model}`.
Say what the column holds and its grain or unit, using only what the SQL shows. If the SQL does not
make a column's meaning clear, say so and mark confidence low. Existing descriptions in this
project, for style:
{examples}

Columns to describe: {columns}

Model SQL:
{sql}"""


def draft(model: str, columns: list[str], client: anthropic.Anthropic) -> list[dict]:
    manifest = json.loads((PROJECT_DIR / "target" / "manifest.json").read_text())
    node = next(n for n in manifest["nodes"].values() if n["resource_type"] == "model" and n["name"] == model)
    sql_path = PROJECT_DIR / node["original_file_path"]
    examples = "\n".join(
        f"- {c}: {m['description']}" for c, m in list(node["columns"].items())[:8] if m.get("description")
    ) or "(none yet)"
    response = client.beta.messages.create(
        model=MODEL,
        max_tokens=16000,
        messages=[{"role": "user", "content": PROMPT.format(
            model=model, examples=examples, columns=", ".join(columns), sql=sql_path.read_text())}],
        output_config={"effort": "medium", "format": {"type": "json_schema", "schema": SCHEMA}},
        betas=["server-side-fallback-2026-07-01"],
        fallbacks="default",
    )
    if response.stop_reason in ("refusal", "max_tokens"):
        raise RuntimeError(f"No draft for {model}: stop reason {response.stop_reason}")
    text = next(b.text for b in response.content if b.type == "text")
    drafted = json.loads(text)["columns"]
    return [c for c in drafted if c["name"] in columns]  # ignore anything it invented


def main() -> None:
    gaps = undocumented()
    wanted = sys.argv[1:] or sorted(gaps)
    client = anthropic.Anthropic()
    out_dir = PROJECT_DIR / "docs_drafts"
    out_dir.mkdir(exist_ok=True)
    for model in wanted:
        cols = [c for c in gaps.get(model, []) if not c.startswith("(")]
        if not cols:
            continue
        drafted = draft(model, cols, client)
        doc = {"version": 2, "models": [{"name": model, "columns": [
            {"name": c["name"], "description": c["description"] + ("  # REVIEW: low confidence" if c["confidence"] == "low" else "")}
            for c in drafted
        ]}]}
        path = out_dir / f"{model}.yml"
        path.write_text("# Drafted by Claude. Check every line against the SQL before copying it.\n" + yaml.safe_dump(doc, sort_keys=False))
        print(f"{model}: {len(drafted)} draft(s) in {path.relative_to(PROJECT_DIR)}")


if __name__ == "__main__":
    main()
