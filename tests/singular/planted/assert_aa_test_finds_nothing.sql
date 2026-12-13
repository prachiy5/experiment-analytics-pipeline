{{ config(tags = ['planted']) }}
-- aa_holdout_check gives both groups the same product. Its primary metric must not be significant,
-- and at most one of its metrics may be significant by chance (about 0.45 expected at alpha 0.05).
with aa as (select * from {{ ref('fct_experiment_readout') }} where experiment_id = 'aa_holdout_check')
select 'primary metric significant' as problem from aa where metric_role = 'primary' and is_significant
union all
select 'too many significant metrics' from aa having count(*) filter (where is_significant) > 1
