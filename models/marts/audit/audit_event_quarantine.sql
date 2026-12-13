{#- Every event that broke the tracking plan, with the reason. Nothing is dropped silently. -#}
select
    event_id,
    event_name,
    user_id,
    platform,
    app_version,
    ingest_date,
    event_date,
    quarantine_reason,
    properties
from {{ ref('int_events__validated') }}
where quarantine_reason is not null
