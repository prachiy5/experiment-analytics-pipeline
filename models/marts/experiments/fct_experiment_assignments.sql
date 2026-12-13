{#-
  Who is in each experiment, and whether they can be analyzed.
  A user enters an experiment at their first exposure. Users whose exposures were logged in more
  than one variant cannot be analyzed (we do not know what they saw), so they are excluded with a
  reason instead of being silently assigned to one side.
-#}
select
    e.experiment_id,
    e.user_id,
    case when e.variant_count = 1 then e.first_variant_alphabetically end   as variant,
    e.first_exposure_at,
    e.exposure_date,
    e.variant_count,
    e.exposure_events,
    case when e.variant_count > 1 then 'logged_in_multiple_variants' end    as excluded_reason,
    e.variant_count = 1                                                      as is_analyzable
from {{ ref('int_experiment_exposures') }} as e
