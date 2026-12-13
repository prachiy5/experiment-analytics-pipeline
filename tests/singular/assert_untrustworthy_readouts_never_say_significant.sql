-- A readout with a sample ratio mismatch must say "do not trust", whatever its p-value.
select * from {{ ref('fct_experiment_readout') }}
where not is_trustworthy and verdict <> 'Do not trust: sample ratio mismatch'
