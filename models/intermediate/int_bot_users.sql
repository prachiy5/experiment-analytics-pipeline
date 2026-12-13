{{ config(materialized = 'table') }}

{#-
  Users whose activity is not humanly possible: more than var('bot_max_events_per_day') events in a
  day, or more than var('bot_max_events_per_minute') in a single minute. Scrapers like these inflate
  impressions and wreck experiment variance, so they are removed before any metric is computed.
-#}
with per_day as (
    select user_id, event_date, count(*) as events
    from {{ ref('int_events__deduped') }}
    group by all
),

per_minute as (
    select user_id, date_trunc('minute', event_at) as minute, count(*) as events
    from {{ ref('int_events__deduped') }}
    group by all
),

flags as (
    select
        coalesce(d.user_id, m.user_id)  as user_id,
        d.max_events_per_day,
        m.max_events_per_minute
    from (select user_id, max(events) as max_events_per_day from per_day group by 1) as d
    full outer join (select user_id, max(events) as max_events_per_minute from per_minute group by 1) as m
        using (user_id)
)

select
    user_id,
    max_events_per_day,
    max_events_per_minute,
    case
        when max_events_per_day > {{ var('bot_max_events_per_day') }} then 'too_many_events_per_day'
        else 'too_many_events_per_minute'
    end as bot_reason
from flags
where max_events_per_day > {{ var('bot_max_events_per_day') }}
   or max_events_per_minute > {{ var('bot_max_events_per_minute') }}
