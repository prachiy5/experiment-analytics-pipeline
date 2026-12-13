{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'delete+insert',
        unique_key = 'ingest_date',
        on_schema_change = 'fail'
    )
}}

{#-
  Every raw event, checked against the tracking plan (tracking_plan/events.yml -> seeds).

  Incremental by partition: each run only reads the ingest_date partitions that landed since the
  last run (plus var('reprocess_days') in case a partition was re-landed) and replaces those
  partitions whole (delete+insert on ingest_date), so re-running a day gives the same result.

  An event that breaks the plan is kept with a quarantine_reason, never dropped silently:
    missing_event_id, missing_user_id, unknown_event_name, invalid_json,
    missing_required_property:<name>, wrong_type:<name>
-#}

with events as (
    select * from {{ ref('stg_raw_events__events') }}
    {% if is_incremental() %}
    where ingest_date >= (
        select max(ingest_date) - interval {{ var('reprocess_days') }} day from {{ this }}
    )
    {% endif %}
),

spec as (
    -- one row per event name, with its property rules as a list of structs
    select
        event_name,
        list({
            'name': property_name,
            'type': property_type,
            'required': is_required
        } order by property_name) as rules
    from {{ ref('tracking_plan_properties') }}
    group by event_name
),

parsed as (
    -- parse only valid JSON, so one malformed payload can't fail the whole partition
    select
        events.*,
        json_valid(events.properties) as is_valid_json,
        case when json_valid(events.properties) then events.properties::json end as props
    from events
),

checked as (
    select
        events.*,
        spec.event_name is not null                                as is_known_event,
        -- required properties that are missing
        list_filter(spec.rules, lambda r:
            coalesce(events.is_valid_json, false) and r.required and json_type(events.props, '$.' || r.name) is null
        )                                                          as missing,
        -- properties that are present but have the wrong JSON type
        list_filter(spec.rules, lambda r:
            json_type(events.props, '$.' || r.name) is not null
            and json_type(events.props, '$.' || r.name) <> 'NULL'
            and not (
                   (r.type = 'string'  and json_type(events.props, '$.' || r.name) = 'VARCHAR')
                or (r.type = 'integer' and json_type(events.props, '$.' || r.name) in ('BIGINT', 'UBIGINT'))
                or (r.type = 'number'  and json_type(events.props, '$.' || r.name) in ('BIGINT', 'UBIGINT', 'DOUBLE'))
                or (r.type = 'boolean' and json_type(events.props, '$.' || r.name) = 'BOOLEAN')
            )
        )                                                          as wrong_type
    from parsed as events
    left join spec using (event_name)
)

select
    event_id,
    event_name,
    user_id,
    client_ts,
    server_ts,
    ingest_date,
    platform,
    app_version,
    country,
    experiments,
    properties,
    event_at,
    event_date,
    used_server_time,
    case
        when event_id is null                then 'missing_event_id'
        when user_id is null                 then 'missing_user_id'
        when not is_known_event              then 'unknown_event_name'
        when not coalesce(is_valid_json, false) then 'invalid_json'
        when len(missing) > 0                then 'missing_required_property:' || missing[1].name
        when len(wrong_type) > 0             then 'wrong_type:' || wrong_type[1].name
    end                                      as quarantine_reason
from checked
