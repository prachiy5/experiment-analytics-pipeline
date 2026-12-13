# Experiment analytics pipeline

[![CI](https://github.com/prachiy5/experiment-analytics-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/prachiy5/experiment-analytics-pipeline/actions/workflows/ci.yml)
[![Orchestration](https://github.com/prachiy5/experiment-analytics-pipeline/actions/workflows/orchestration.yml/badge.svg)](https://github.com/prachiy5/experiment-analytics-pipeline/actions/workflows/orchestration.yml)

An end-to-end analytics engineering project for **Lumen**, a made-up visual discovery app where people
browse a feed of ideas, search, and save ideas to boards. It takes raw product event logs to
trustworthy A/B test readouts and governed metrics:

1. **Instrumentation standard.** A versioned tracking plan that every raw event is checked against.
2. **Pipeline.** dbt on DuckDB over a Hive-partitioned Parquet lake of **41.6 million events**, with
   nested and JSON fields, late data, duplicates, broken device clocks, bots and logging bugs.
3. **Experimentation.** Exposure-based assignment, sample ratio mismatch (SRM) checks, CUPED variance
   reduction, the delta method for ratio metrics, and guardrails, all in SQL and tested.
4. **Orchestration.** An Airflow 3 DAG (Astronomer Cosmos) that lands each day, builds and tests every
   model as its own task, stops on bad data, and is proven safe to backfill and re-run.
5. **Self-serve metrics.** A MetricFlow semantic layer, and an AI assistant that answers questions from
   it **only after checking every number** against an independent SQL rebuild.

Everything runs locally for free: no cloud account, no warehouse bill.

## Results on the simulated data

The generator (`scripts/generate_data.py`) plants known effects and known problems, so the pipeline's
answers can be checked against the truth. These are real outputs from `dbt build` on 60,000 users
over 6 weeks (Oct 1 to Nov 11, 2026).

| Experiment | What the readout says | Why that is right |
|---|---|---|
| `home_feed_ranker_v2` | Saves per user **+4.85%** (95% CI +3.5% to +6.2%) after CUPED. Guardrail: hides **+2.3%**, also significant. | The generator raises saves 4% plus a novelty bump that fades in days. The raw lift (+5.7%) is inflated by that bump; the daily lift table shows it fall from +12.5% on day 0 to 3 to 5% after a week. A real ship decision weighs the hides guardrail. |
| `search_autocomplete_v3` | **Do not trust: sample ratio mismatch.** 48.1% in treatment, chi-square 72.3. | Android treatment users who crash never log exposure, and they are the less engaged users. The biased sample makes treatment look +2.2% on sessions. Every metric for this test is marked untrustworthy instead of shipped. |
| `aa_holdout_check` | No significant difference on any metric. | It is an A/A test: both groups get the same product. |

* **CUPED** cut variance by about 48 to 53% on most metrics, using each user's 14 days before the test.
* **159 users** logged in both variants because of an assignment bug are excluded from both, never
  forced into one.
* **Data quality:** of 41,585,498 raw events, 79,035 were quarantined (tracking-plan violations),
  612,838 were duplicates, 3,432,426 came from 59 bot accounts and 1,328,332 arrived late. Every one is
  accounted for (`assert_every_raw_event_is_accounted_for`). The two quarantine spikes (an Android
  release dropping `item_id` on saves, and a web typo `impresion`) are matched to known incidents, so
  the build passes; an unexplained spike fails it.

## Architecture

```mermaid
flowchart LR
    TP[tracking_plan/events.yml] -->|compile| SEEDS[(tracking plan seeds)]
    GEN[generate_data.py] --> OUT[outbox: daily logs]
    OUT -->|land_partition| RAW[(raw lake\ningest_date=YYYY-MM-DD\nParquet)]
    RAW --> STG[stg_raw_events__events\nflatten structs, fix clocks]
    SEEDS --> VAL
    STG --> VAL[int_events__validated\nincremental by partition\nquarantine with reason]
    VAL --> DEDUP[int_events__deduped] --> CLEAN[int_events__clean\nbots removed]
    DEDUP --> BOTS[int_bot_users] --> CLEAN
    CLEAN --> SESS[int_sessions] --> DAILY[fct_user_daily\nincremental, late-data safe]
    CLEAN --> DAILY
    CLEAN --> EXP[int_experiment_exposures] --> ASSIGN[fct_experiment_assignments]
    ASSIGN --> UM[fct_experiment_user_metrics\npre and post periods]
    DAILY --> UM
    ASSIGN --> SRM[fct_experiment_srm]
    UM --> READ[fct_experiment_readout\nCUPED, delta method, verdict]
    SRM --> READ
    VAL --> HEALTH[audit_pipeline_health_daily]
    DAILY --> SL[MetricFlow semantic layer] --> AI[metrics assistant\nverified answers]
```

## What is in it

### 1. Tracking plan (`tracking_plan/`)

`events.yml` defines 8 events and their typed, required or optional properties. It compiles to seeds
that SQL joins to, and CI fails if they drift. `int_events__validated` checks each event's JSON
properties against the plan with DuckDB list lambdas and keeps violations with a reason such as
`missing_required_property:item_id`. See [tracking_plan/README.md](tracking_plan/README.md).

### 2. Pipeline (`models/`)

* **Partitioned lake, partition pruning.** Raw events are Hive-partitioned by `ingest_date`. A
  one-day question reads 1 of 46 partitions (`scripts/benchmark_partition_pruning.py`).
* **Incremental by partition.** `int_events__validated` replaces whole `ingest_date` partitions
  (delete+insert), and `fct_user_daily` rebuilds only the user-days touched by newly landed
  partitions, so late events update days already built. An incremental run takes **5 seconds versus
  46 seconds** for a full rebuild, and `scripts/prove_incremental.sh` proves the result is identical.
* **Event time.** Device clocks set to 1970 or 10 years ahead fall back to server time.
* **Sessions** with window functions (30-minute gap), **bot filtering** on events per day and per minute.
* **Model contract** on `fct_experiment_readout`, so its columns and types cannot change by accident.

### 3. Experiment analysis (`models/marts/experiments/`)

* Users are analyzed from their **first exposure**, not from assignment.
* **SRM** check with a chi-square test; an experiment with SRM gets "Do not trust" on every metric.
* **CUPED** with a pooled theta from the pre-period; **delta method** for ratio metrics like save rate.
* Normal CDF and p-values in SQL (`macros/stats.sql`), tested against known values.
* Primary, secondary and guardrail metrics come from the experiment registry seed.

### 4. Orchestration (`orchestration/`)

`lumen_daily_pipeline` runs once per day:

```
land_partition -> wait_for_partition (sensor on _SUCCESS) -> dbt (46 tasks: every model, then its tests)
               -> quality_gate -> publish_readout
```

* Each dbt model and its tests are separate Airflow tasks with retries, through Cosmos, read from the
  dbt manifest so the scheduler never runs dbt to parse the DAG.
* `ingest_through = {{ ds }}`, so a backfilled day sees exactly the data a live run would have seen.
* The quality gate fails without retrying when a day's quarantine rate is high and no known incident
  explains it.
* `orchestration/prove_backfill.sh` backfills three days with the real DAG, re-runs the last day, and
  checks the results equal a one-shot build row for row.

### 5. Semantic layer and metrics assistant (`models/semantic/`, `assistant/`)

12 governed metrics (saves, save rate, click-through rate, active users, saves per active user, hide
rate and more) with platform, country and time dimensions.

The assistant answers questions like *"What was the save rate on Android by week in October?"*:

1. **Plan.** Claude turns the question into a structured query plan (JSON schema output) that may only
   name metrics and dimensions from the semantic layer. It never writes SQL and never sees data. It is
   told to refuse when no metric fits, rather than guess.
2. **Check the plan.** Unknown metrics, dimensions, or dates outside the data are rejected.
3. **Run it** through MetricFlow, the governed definitions.
4. **Prove it.** The same numbers are rebuilt with independent SQL from the mart tables. If any value
   differs, no answer is shown.

`assistant/eval/` holds a 30-question gold set (20 answerable, 10 that must be refused, including a
prompt-injection attempt) and a scorer. The verifier and planner tests run in CI without API calls.
Running the gold-set eval needs your own Anthropic credentials, so no accuracy figure is claimed here.

`python -m assistant.draft_docs` drafts missing column descriptions for review, and CI's
`check_docs_coverage.py` fails when any model or column is undocumented.

## Run it

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export DBT_PROFILES_DIR=.

python scripts/generate_data.py --land-all     # about 1.5 minutes, 2.2 GB in data/
dbt build                                      # about 2 minutes, 91 checks
mf query --metrics save_rate --group-by metric_time__week,user_day__platform

./scripts/prove_incremental.sh                 # incremental equals full rebuild
python scripts/benchmark_partition_pruning.py

# Metrics assistant
python -m pytest -q assistant/tests                       # no API calls
ant auth login   # or set ANTHROPIC_API_KEY
python -m assistant.ask "Which country has the highest click-through rate?"
python -m assistant.eval.run_eval
```

Airflow runs in its own virtualenv (see `orchestration/requirements.txt`), with
`LUMEN_DBT_EXECUTABLE` pointing at the dbt above:

```bash
python -m pytest -q orchestration/tests
LUMEN_DBT_EXECUTABLE=$PWD/.venv/bin/dbt ./orchestration/prove_backfill.sh
```

`python scripts/generate_data.py --users 3000` makes a small dataset for quick runs; the
planted-answer tests in `tests/singular/planted/` need the full 60,000 users to have the power to
detect the effects.

## Tests

| Kind | Examples |
|---|---|
| Unit tests (dbt) | tracking-plan violations are caught with the right reason; sessions split after 30 idle minutes; broken clocks fall back to server time |
| Data tests | keys unique and not null, accepted values, ranges, relationships, contract on the readout |
| Pipeline invariants | every raw event accounted for; incremental equals full rebuild; CUPED never widens a confidence interval; untrustworthy readouts never say significant; no user analyzed in two variants |
| Planted answers | SRM found only in the autocomplete test; ranker lift recovered within 3 to 8%; A/A test finds nothing; double-logged users excluded |
| Python | DAG shape and settings; idempotent landing; query-plan checks; MetricFlow equals SQL rebuild |

## Layout

```
tracking_plan/      instrumentation standard
scripts/            data simulator, landing, tracking-plan compiler, benchmarks, docs coverage
models/             staging -> intermediate -> marts (core, experiments, audit) + semantic layer
macros/             raw-file registration, statistics, generic tests
tests/singular/     pipeline invariants and planted-answer tests
orchestration/      Airflow DAG, tests, backfill proof
assistant/          metrics assistant, verifier, gold-set eval, docs drafter
```

Built with dbt Core 1.12, DuckDB, MetricFlow, Airflow 3.1 with Astronomer Cosmos, and the Claude API.
