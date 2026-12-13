{{ config(tags = ['planted']) }}
-- Users the assignment service logged in both variants are excluded, never forced into one.
select 'no users excluded for multiple variants' as problem
from {{ ref('fct_experiment_assignments') }}
where experiment_id = 'home_feed_ranker_v2'
having count(*) filter (where excluded_reason = 'logged_in_multiple_variants') = 0
