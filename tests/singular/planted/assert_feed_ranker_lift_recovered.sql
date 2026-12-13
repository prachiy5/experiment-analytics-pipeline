{{ config(tags = ['planted']) }}
-- The generator raises saves by 4% for home_feed_ranker_v2 treatment users, plus a novelty bump
-- that fades over a few days. The readout must find a significant lift in that range.
select * from {{ ref('fct_experiment_readout') }}
where experiment_id = 'home_feed_ranker_v2'
  and metric_name = 'saves_per_user'
  and not (is_significant and cuped_relative_lift between 0.03 and 0.08)
