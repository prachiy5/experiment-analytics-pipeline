{{ config(contract = {'enforced': true}) }}

{#-
  The experiment readout: one row per experiment per metric, control vs treatment.

  Mean metrics (saves per user, sessions per user, ...):
    - Welch-style z test on the per-user means.
    - CUPED: the same metric from the 14 days before the experiment is a strong predictor of the
      outcome and is independent of the treatment, so we subtract theta * (pre - mean(pre)) from
      each user's outcome. Same expected lift, lower variance, narrower confidence interval.
      theta = cov(post, pre) / var(pre), pooled across both variants.
  Ratio metrics (save rate = saves / impressions):
    - The unit of randomization is the user, not the impression, so impressions from the same
      user are not independent. The delta method gives the right variance of a ratio of means.
  Relative confidence intervals treat the control mean as fixed (a standard approximation at this
  sample size).
  If the experiment has a sample ratio mismatch, every row is marked untrustworthy.
-#}

{% set mean_metrics = [
    ('saves_per_user',       'post_saves',       'pre_saves'),
    ('impressions_per_user', 'post_impressions', 'pre_impressions'),
    ('clicks_per_user',      'post_clicks',      'pre_clicks'),
    ('hides_per_user',       'post_hides',       'pre_hides'),
    ('searches_per_user',    'post_searches',    'pre_searches'),
    ('sessions_per_user',    'post_sessions',    'pre_sessions'),
    ('active_days_per_user', 'post_active_days', 'pre_active_days'),
] %}
{% set ratio_metrics = [
    ('save_rate',           'post_saves',  'post_impressions'),
    ('click_through_rate',  'post_clicks', 'post_impressions'),
] %}
{% set z = z_critical() %}

with users as (
    select m.*, x.control_variant, x.treatment_variant
    from {{ ref('fct_experiment_user_metrics') }} as m
    inner join {{ ref('experiments') }} as x using (experiment_id)
),

-- ---------- mean metrics (with CUPED) ----------
long as (
    {% for name, post, pre in mean_metrics %}
    select experiment_id, user_id, variant, control_variant, treatment_variant,
           '{{ name }}' as metric_name, {{ post }}::double as y, {{ pre }}::double as x
    from users
    {% if not loop.last %}union all{% endif %}
    {% endfor %}
),

theta as (
    select
        experiment_id, metric_name,
        case when var_pop(x) > 0 then covar_pop(y, x) / var_pop(x) else 0 end as theta,
        avg(x) as mean_x
    from long
    group by all
),

adjusted as (
    select long.*, long.y - theta.theta * (long.x - theta.mean_x) as y_adj
    from long inner join theta using (experiment_id, metric_name)
),

mean_stats as (
    select
        experiment_id, metric_name,
        count(*) filter (where variant = control_variant)                 as n_c,
        count(*) filter (where variant = treatment_variant)               as n_t,
        avg(y) filter (where variant = control_variant)                   as mean_c,
        avg(y) filter (where variant = treatment_variant)                 as mean_t,
        var_samp(y) filter (where variant = control_variant)              as var_c,
        var_samp(y) filter (where variant = treatment_variant)            as var_t,
        avg(y_adj) filter (where variant = control_variant)               as adj_mean_c,
        avg(y_adj) filter (where variant = treatment_variant)             as adj_mean_t,
        var_samp(y_adj) filter (where variant = control_variant)          as adj_var_c,
        var_samp(y_adj) filter (where variant = treatment_variant)        as adj_var_t
    from adjusted
    group by all
),

mean_results as (
    select
        experiment_id,
        metric_name,
        'mean'                                                as metric_type,
        n_c, n_t, mean_c, mean_t,
        mean_t - mean_c                                       as diff,
        sqrt(var_c / n_c + var_t / n_t)                       as se,
        adj_mean_t - adj_mean_c                               as cuped_diff,
        sqrt(adj_var_c / n_c + adj_var_t / n_t)               as cuped_se
    from mean_stats
),

-- ---------- ratio metrics (delta method) ----------
ratio_long as (
    {% for name, num, den in ratio_metrics %}
    select experiment_id, user_id, variant, control_variant, treatment_variant,
           '{{ name }}' as metric_name, {{ num }}::double as num, {{ den }}::double as den
    from users
    {% if not loop.last %}union all{% endif %}
    {% endfor %}
),

ratio_variant as (
    select
        experiment_id, metric_name,
        variant = control_variant                     as is_control,
        count(*)                                      as n,
        avg(num)                                      as mean_num,
        avg(den)                                      as mean_den,
        var_samp(num)                                 as var_num,
        var_samp(den)                                 as var_den,
        covar_samp(num, den)                          as cov_nd
    from ratio_long
    group by all
),

ratio_var as (
    select
        *,
        mean_num / mean_den                                                          as ratio,
        (var_num - 2 * (mean_num / mean_den) * cov_nd
            + power(mean_num / mean_den, 2) * var_den) / (n * power(mean_den, 2))    as var_ratio
    from ratio_variant
),

ratio_results as (
    select
        c.experiment_id,
        c.metric_name,
        'ratio'                                       as metric_type,
        c.n as n_c, t.n as n_t,
        c.ratio as mean_c, t.ratio as mean_t,
        t.ratio - c.ratio                             as diff,
        sqrt(c.var_ratio + t.var_ratio)               as se,
        null::double                                  as cuped_diff,
        null::double                                  as cuped_se
    from ratio_var as c
    inner join ratio_var as t
        on c.experiment_id = t.experiment_id and c.metric_name = t.metric_name
       and c.is_control and not t.is_control
),

results as (
    select * from mean_results
    union all
    select * from ratio_results
),

scored as (
    select
        r.*,
        {{ two_sided_p('r.diff / nullif(r.se, 0)') }}                as p_value,
        {{ two_sided_p('r.cuped_diff / nullif(r.cuped_se, 0)') }}    as cuped_p_value
    from results as r
),

final as (
    select
        s.experiment_id,
        s.metric_name,
        s.metric_type,
        case
            when s.metric_name = x.primary_metric then 'primary'
            when list_contains(string_split(x.guardrail_metrics, '|'), s.metric_name) then 'guardrail'
            else 'secondary'
        end                                                           as metric_role,
        s.n_c                                                         as control_users,
        s.n_t                                                         as treatment_users,
        s.mean_c                                                      as control_value,
        s.mean_t                                                      as treatment_value,
        s.diff                                                        as absolute_diff,
        s.diff / s.mean_c                                             as relative_lift,
        (s.diff - {{ z }} * s.se) / s.mean_c                          as relative_ci_low,
        (s.diff + {{ z }} * s.se) / s.mean_c                          as relative_ci_high,
        s.p_value,
        s.cuped_diff / s.mean_c                                       as cuped_relative_lift,
        (s.cuped_diff - {{ z }} * s.cuped_se) / s.mean_c              as cuped_relative_ci_low,
        (s.cuped_diff + {{ z }} * s.cuped_se) / s.mean_c              as cuped_relative_ci_high,
        s.cuped_p_value,
        1 - power(s.cuped_se / nullif(s.se, 0), 2)                    as cuped_variance_reduction,
        srm.has_srm,
        coalesce(s.cuped_p_value, s.p_value)                          as decision_p_value,
        coalesce(s.cuped_diff, s.diff)                                as decision_diff
    from scored as s
    inner join {{ ref('experiments') }} as x using (experiment_id)
    inner join {{ ref('fct_experiment_srm') }} as srm using (experiment_id)
)

select
    experiment_id::varchar                                       as experiment_id,
    metric_name::varchar                                         as metric_name,
    metric_type::varchar                                         as metric_type,
    metric_role::varchar                                         as metric_role,
    control_users::bigint                                        as control_users,
    treatment_users::bigint                                      as treatment_users,
    round(control_value, 6)::double                              as control_value,
    round(treatment_value, 6)::double                            as treatment_value,
    round(absolute_diff, 6)::double                              as absolute_diff,
    round(relative_lift, 6)::double                              as relative_lift,
    round(relative_ci_low, 6)::double                            as relative_ci_low,
    round(relative_ci_high, 6)::double                           as relative_ci_high,
    round(p_value, 6)::double                                    as p_value,
    round(cuped_relative_lift, 6)::double                        as cuped_relative_lift,
    round(cuped_relative_ci_low, 6)::double                      as cuped_relative_ci_low,
    round(cuped_relative_ci_high, 6)::double                     as cuped_relative_ci_high,
    round(cuped_p_value, 6)::double                              as cuped_p_value,
    round(cuped_variance_reduction, 4)::double                   as cuped_variance_reduction,
    (decision_p_value < {{ var('alpha') }})::boolean              as is_significant,
    (not has_srm)::boolean                                       as is_trustworthy,
    (case
        when has_srm then 'Do not trust: sample ratio mismatch'
        when decision_p_value >= {{ var('alpha') }} then 'No significant difference'
        when decision_diff > 0 then 'Significant increase'
        else 'Significant decrease'
    end)::varchar                                                as verdict
from final
