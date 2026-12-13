{{ config(materialized = 'table') }}

{#-
  The events every metric is built on: valid, de-duplicated, bots removed, and the JSON properties
  parsed into typed columns.
-#}
select
    e.event_id,
    e.event_name,
    e.user_id,
    e.event_at,
    e.event_date,
    e.server_ts,
    e.ingest_date,
    e.platform,
    e.app_version,
    e.country,
    e.experiments,
    json_extract_string(e.properties, '$.item_id')               as item_id,
    json_extract_string(e.properties, '$.surface')               as surface,
    json_extract_string(e.properties, '$.experiment_id')         as experiment_id,
    json_extract_string(e.properties, '$.variant')               as variant,
    try_cast(json_extract(e.properties, '$.used_autocomplete') as boolean) as used_autocomplete
from {{ ref('int_events__deduped') }} as e
anti join {{ ref('int_bot_users') }} as b
    on e.user_id = b.user_id
