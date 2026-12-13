{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'delete+insert',
        unique_key = 'user_day_id',
        on_schema_change = 'fail'
    )
}}

{#-
  One row per user per day they were active. The base table for product metrics and experiments.

  Incremental and safe for late data. A phone that was offline uploads Monday's events on
  Wednesday, so they land in Wednesday's partition. Filtering on event_date would miss them. So:
    1. take events from partitions ingested since the last run (minus var('reprocess_days')),
    2. collect the (user, event_date) pairs they touch,
    3. rebuild those pairs from all events and replace them (delete+insert).
  A test checks the result equals a full rebuild.
-#}

with events as (
    select * from {{ ref('int_events__clean') }}
),

{% if is_incremental() %}
touched as (
    select distinct user_id, event_date
    from events
    where ingest_date >= (
        select max(last_ingest_date) - interval {{ var('reprocess_days') }} day from {{ this }}
    )
),

events_to_rebuild as (
    select events.* from events inner join touched using (user_id, event_date)
),

sessions_to_rebuild as (
    select s.* from {{ ref('int_sessions') }} as s
    inner join touched on s.user_id = touched.user_id and s.session_date = touched.event_date
),
{% else %}
events_to_rebuild as (select * from events),
sessions_to_rebuild as (select * from {{ ref('int_sessions') }}),
{% endif %}

daily as (
    select
        user_id,
        event_date,
        count(*)                                                    as events,
        count(*) filter (where event_name = 'app_open')             as app_opens,
        count(*) filter (where event_name = 'impression')           as impressions,
        count(*) filter (where event_name = 'click')                as clicks,
        count(*) filter (where event_name = 'save')                 as saves,
        count(*) filter (where event_name = 'hide')                 as hides,
        count(*) filter (where event_name = 'search')               as searches,
        count(*) filter (where event_name = 'follow')               as follows,
        any_value(platform order by event_at)                       as platform,
        max(ingest_date)                                            as last_ingest_date
    from events_to_rebuild
    group by all
),

sessions as (
    select user_id, session_date as event_date, count(*) as sessions
    from sessions_to_rebuild
    group by all
)

select
    (daily.user_id || '|' || daily.event_date::varchar)::varchar   as user_day_id,
    daily.user_id::varchar                                          as user_id,
    daily.event_date::date                                          as event_date,
    daily.platform::varchar                                         as platform,
    daily.events::bigint                                            as events,
    coalesce(sessions.sessions, 0)::bigint                          as sessions,
    daily.app_opens::bigint                                         as app_opens,
    daily.impressions::bigint                                       as impressions,
    daily.clicks::bigint                                            as clicks,
    daily.saves::bigint                                             as saves,
    daily.hides::bigint                                             as hides,
    daily.searches::bigint                                          as searches,
    daily.follows::bigint                                           as follows,
    daily.last_ingest_date::date                                    as last_ingest_date
from daily
left join sessions using (user_id, event_date)
