select experiment_id, user_id
from {{ ref('fct_experiment_user_metrics') }}
group by all
having count(distinct variant) > 1
