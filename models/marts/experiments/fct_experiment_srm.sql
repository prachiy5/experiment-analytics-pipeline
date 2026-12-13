{#-
  Sample ratio mismatch (SRM) check. If the experiment was set up for a 50/50 split but the
  exposure logs show 50/46, something is dropping users from one side (a crash, a logging bug, a
  redirect), and every metric in the readout is biased. A chi-square test with 1 degree of freedom
  flags it; p below var('srm_alpha') means "do not trust this readout".
-#}
with counts as (
    select
        a.experiment_id,
        count(*) filter (where a.variant = x.control_variant)    as control_users,
        count(*) filter (where a.variant = x.treatment_variant)  as treatment_users,
        any_value(x.expected_treatment_share)                    as expected_treatment_share
    from {{ ref('fct_experiment_assignments') }} as a
    inner join {{ ref('experiments') }} as x using (experiment_id)
    where a.is_analyzable
    group by 1
),

chi as (
    select
        *,
        control_users + treatment_users                                   as total_users,
        treatment_users::double / (control_users + treatment_users)       as observed_treatment_share,
        power(treatment_users - (control_users + treatment_users) * expected_treatment_share, 2)
            / ((control_users + treatment_users) * expected_treatment_share)
        + power(control_users - (control_users + treatment_users) * (1 - expected_treatment_share), 2)
            / ((control_users + treatment_users) * (1 - expected_treatment_share))
                                                                          as chi_square
    from counts
)

select
    experiment_id,
    control_users,
    treatment_users,
    total_users,
    expected_treatment_share,
    round(observed_treatment_share, 5)                                    as observed_treatment_share,
    round(chi_square, 4)                                                  as chi_square,
    -- chi-square with 1 df: P(X > c) = 2 * (1 - Phi(sqrt(c)))
    {{ two_sided_p('sqrt(chi_square)') }}                                  as p_value,
    {{ two_sided_p('sqrt(chi_square)') }} < {{ var('srm_alpha') }}          as has_srm
from chi
