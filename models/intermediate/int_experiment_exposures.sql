{#-
  One row per user per experiment: when they first reached the changed surface, and which
  variant(s) the exposure events said they were in. Only exposures inside the experiment's
  start and end dates count.
-#}
select
    x.experiment_id,
    c.user_id,
    min(c.event_at)                           as first_exposure_at,
    cast(min(c.event_at) as date)             as exposure_date,
    count(distinct c.variant)                 as variant_count,
    min(c.variant)                            as first_variant_alphabetically,
    count(*)                                  as exposure_events
from {{ ref('int_events__clean') }} as c
inner join {{ ref('experiments') }} as x
    on c.experiment_id = x.experiment_id
   and c.event_date between x.start_date and x.end_date
where c.event_name = 'experiment_exposure'
group by all
