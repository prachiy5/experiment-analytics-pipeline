-- Nothing is dropped silently: every raw event is either clean, quarantined, a duplicate or from a bot.
with raw as (select count(*) as n from {{ ref('stg_raw_events__events') }}),
health as (
    select sum(clean_events + quarantined_events + duplicate_events + bot_events) as n
    from {{ ref('audit_pipeline_health_daily') }}
)
select raw.n as raw_events, health.n as accounted_events
from raw, health
where raw.n <> health.n
