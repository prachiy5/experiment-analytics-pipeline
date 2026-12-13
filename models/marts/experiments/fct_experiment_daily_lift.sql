{#-
  Novelty check: does the treatment effect fade as users get used to the change?
  Saves per active user, by days since the user's first exposure, control vs treatment.
  A lift that starts high and settles lower is a novelty effect; judge the experiment on the
  settled lift, not the first days.
-#}
with days as (
    select
        a.experiment_id,
        a.variant,
        datediff('day', a.exposure_date, d.event_date)    as days_since_exposure,
        d.saves
    from {{ ref('fct_experiment_assignments') }} as a
    inner join {{ ref('experiments') }} as x using (experiment_id)
    inner join {{ ref('fct_user_daily') }} as d
        on d.user_id = a.user_id
       and d.event_date between a.exposure_date and x.end_date
    where a.is_analyzable
),

by_day as (
    select
        experiment_id,
        days_since_exposure,
        count(*) filter (where variant = 'control')                as control_active_users,
        count(*) filter (where variant = 'treatment')              as treatment_active_users,
        avg(saves) filter (where variant = 'control')              as control_saves_per_active_user,
        avg(saves) filter (where variant = 'treatment')            as treatment_saves_per_active_user
    from days
    group by all
)

select
    *,
    treatment_saves_per_active_user / control_saves_per_active_user - 1 as relative_lift
from by_day
where days_since_exposure <= 21
