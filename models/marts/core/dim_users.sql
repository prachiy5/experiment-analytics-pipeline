with activity as (
    select user_id, min(event_date) as first_active_date, max(event_date) as last_active_date,
           count(*) as active_days
    from {{ ref('fct_user_daily') }}
    group by 1
)

select
    u.user_id,
    u.signup_date,
    u.country,
    u.primary_platform,
    a.first_active_date,
    a.last_active_date,
    coalesce(a.active_days, 0)              as active_days,
    b.user_id is not null                   as is_bot,
    b.bot_reason
from {{ ref('stg_raw_users__users') }} as u
left join activity as a using (user_id)
left join {{ ref('int_bot_users') }} as b using (user_id)
