-- CUPED uses the regression coefficient that minimizes variance, so it should never make a
-- confidence interval wider (small tolerance for per-variant rounding).
select experiment_id, metric_name, relative_ci_high - relative_ci_low as raw_width,
       cuped_relative_ci_high - cuped_relative_ci_low as cuped_width
from {{ ref('fct_experiment_readout') }}
where metric_type = 'mean'
  and (cuped_relative_ci_high - cuped_relative_ci_low) > 1.01 * (relative_ci_high - relative_ci_low)
