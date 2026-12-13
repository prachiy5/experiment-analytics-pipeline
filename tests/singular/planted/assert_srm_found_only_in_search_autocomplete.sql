{{ config(tags = ['planted']) }}
-- The generator drops exposure logs for some Android treatment users of search_autocomplete_v3.
select experiment_id, has_srm
from {{ ref('fct_experiment_srm') }}
where has_srm <> (experiment_id = 'search_autocomplete_v3')
