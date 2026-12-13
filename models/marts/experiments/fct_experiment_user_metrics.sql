{#-
  One row per analyzable user per experiment, with two windows of the same metrics:
    pre_*  : the var('cuped_preperiod_days') days before the experiment started (CUPED covariate)
    post_* : from the user's exposure date to the end of the experiment (the outcome)
  Users with no activity in a window get zeros, not nulls, so means include them.
-#}
{% set metrics = ['saves', 'impressions', 'clicks', 'hides', 'searches', 'sessions'] %}

with assignments as (
    select a.*, x.start_date, x.end_date
    from {{ ref('fct_experiment_assignments') }} as a
    inner join {{ ref('experiments') }} as x using (experiment_id)
    where a.is_analyzable
),

daily as (
    select * from {{ ref('fct_user_daily') }}
)

select
    a.experiment_id,
    a.user_id,
    a.variant,
    a.exposure_date,
    {% for m in metrics %}
    coalesce(sum(d.{{ m }}) filter (
        where d.event_date between a.start_date - interval {{ var('cuped_preperiod_days') }} day
                               and a.start_date - interval 1 day), 0)            as pre_{{ m }},
    {% endfor %}
    count(d.event_date) filter (
        where d.event_date between a.start_date - interval {{ var('cuped_preperiod_days') }} day
                               and a.start_date - interval 1 day)                as pre_active_days,
    {% for m in metrics %}
    coalesce(sum(d.{{ m }}) filter (
        where d.event_date between a.exposure_date and a.end_date), 0)          as post_{{ m }},
    {% endfor %}
    count(d.event_date) filter (
        where d.event_date between a.exposure_date and a.end_date)              as post_active_days
from assignments as a
left join daily as d
    on d.user_id = a.user_id
   and d.event_date between a.start_date - interval {{ var('cuped_preperiod_days') }} day and a.end_date
group by all
