-- The incremental fct_user_daily must equal a fresh rebuild from all clean events.
-- Run scripts/prove_incremental.sh to exercise this after loading late partitions.
with rebuilt as (
    select user_id, event_date, count(*) as events, count(*) filter (where event_name = 'save') as saves
    from {{ ref('int_events__clean') }}
    group by all
),
current as (
    select user_id, event_date, events, saves from {{ ref('fct_user_daily') }}
)
select coalesce(r.user_id, c.user_id) as user_id, coalesce(r.event_date, c.event_date) as event_date,
       r.events as rebuilt_events, c.events as incremental_events, r.saves as rebuilt_saves, c.saves as incremental_saves
from rebuilt as r
full outer join current as c using (user_id, event_date)
where r.events is distinct from c.events or r.saves is distinct from c.saves
