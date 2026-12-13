{{ config(materialized = 'table') }}

{#-
  Sessions: a new session starts when a user has been idle for more than
  var('session_gap_minutes') minutes. Built with window functions over each user's events.
-#}
with ordered as (
    select
        user_id,
        event_at,
        case
            when lag(event_at) over (partition by user_id order by event_at, event_id) is null then 1
            when event_at - lag(event_at) over (partition by user_id order by event_at, event_id)
                 > interval {{ var('session_gap_minutes') }} minute then 1
            else 0
        end as is_new_session
    from {{ ref('int_events__clean') }}
),

numbered as (
    select
        *,
        sum(is_new_session) over (
            partition by user_id order by event_at
            rows between unbounded preceding and current row
        ) as session_number
    from ordered
)

select
    user_id || '-' || session_number::varchar  as session_id,
    user_id,
    session_number,
    min(event_at)                              as session_start_at,
    max(event_at)                              as session_end_at,
    cast(min(event_at) as date)                as session_date,
    count(*)                                   as events
from numbered
group by user_id, session_number
