{#-
  One row per ingest_date partition: how much landed, how much was quarantined and why, how much
  was duplicated, late or from bots. A day whose quarantine rate is above var('max_quarantine_rate')
  needs a matching incident in seeds/known_data_incidents.csv; if not, needs_attention is true and
  the test on this model fails the build.
-#}
with validated as (
    select
        ingest_date,
        count(*)                                                   as raw_events,
        count(*) filter (where quarantine_reason is not null)      as quarantined_events
    from {{ ref('int_events__validated') }}
    group by 1
),

top_reason as (
    select ingest_date, quarantine_reason as top_quarantine_reason
    from {{ ref('int_events__validated') }}
    where quarantine_reason is not null
    group by ingest_date, quarantine_reason
    qualify row_number() over (partition by ingest_date order by count(*) desc, quarantine_reason) = 1
),

deduped as (
    select
        ingest_date,
        count(*)                                                   as unique_events,
        count(*) filter (where ingest_date > event_date)           as late_events
    from {{ ref('int_events__deduped') }}
    group by 1
),

clean as (
    select ingest_date, count(*) as clean_events
    from {{ ref('int_events__clean') }}
    group by 1
),

joined as (
    select
        v.ingest_date,
        v.raw_events,
        v.quarantined_events,
        v.quarantined_events::double / v.raw_events                         as quarantine_rate,
        t.top_quarantine_reason,
        v.raw_events - v.quarantined_events - coalesce(d.unique_events, 0)  as duplicate_events,
        coalesce(d.late_events, 0)                                          as late_events,
        coalesce(d.unique_events, 0) - coalesce(c.clean_events, 0)          as bot_events,
        coalesce(c.clean_events, 0)                                         as clean_events
    from validated as v
    left join top_reason as t using (ingest_date)
    left join deduped as d using (ingest_date)
    left join clean as c using (ingest_date)
)

select
    j.*,
    i.incident_id,
    j.quarantine_rate > {{ var('max_quarantine_rate') }} and i.incident_id is null   as needs_attention
from joined as j
left join {{ ref('known_data_incidents') }} as i
    on j.ingest_date between i.start_date and i.end_date
   and j.top_quarantine_reason = i.quarantine_reason
