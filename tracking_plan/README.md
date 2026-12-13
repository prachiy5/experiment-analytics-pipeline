# Tracking plan standard

`events.yml` is the contract between the teams that log product events and everyone who uses them.
It is the single place an event is defined. The pipeline enforces it on every raw event.

## Rules

1. **Every event is in the plan.** An event name that is not listed is quarantined with
   `unknown_event_name`. A typo such as `impresion` never reaches a dashboard.
2. **Names are snake_case**, `object_action` or a plain verb: `app_open`, `save`, `search`.
3. **Every event has the envelope**: `event_id`, `event_name`, `user_id`, `client_ts`, `server_ts`,
   `context` (platform, app version, country) and the list of experiments the user is in.
4. **Properties are typed** (`string`, `integer`, `number`, `boolean`) and either required or optional.
   A missing required property is quarantined as `missing_required_property:<name>`; a value of the
   wrong JSON type as `wrong_type:<name>`.
5. **Experiment exposure is logged once per surface** with `experiment_exposure`
   (`experiment_id`, `variant`, `surface`). Analysis counts a user from their first exposure, never
   from assignment, so users who never saw the change do not dilute the result.
6. **Breaking changes bump `version`.** Making a property required, renaming or removing anything
   is breaking. Adding an optional property is not.

## How it is enforced

```
tracking_plan/events.yml --compile_tracking_plan.py--> seeds/tracking_plan_*.csv
raw event --int_events__validated--> valid, or kept with a quarantine_reason
quarantine --audit_pipeline_health_daily--> daily rate, top reason, matched known incident
```

* CI runs `python scripts/compile_tracking_plan.py --check`, so the seeds can never drift from the YAML.
* Quarantined events are kept in `audit_event_quarantine`, never dropped, so a fix can be replayed.
* A day whose quarantine rate is above `max_quarantine_rate` (0.5%) fails the build unless
  `seeds/known_data_incidents.csv` names the incident. That is the quality gate in the Airflow DAG too.

## Adding an event

1. Add it to `events.yml` with an owner and its properties.
2. Run `python scripts/compile_tracking_plan.py`.
3. Open a pull request. CI checks the seeds and the unit test
   `validation_catches_tracking_plan_violations`.
