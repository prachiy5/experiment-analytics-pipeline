{{ config(materialized = 'table') }}

{#-
  Valid events with client retries removed. Delivery is at-least-once, so the same event_id can
  arrive twice, sometimes in different ingest_date partitions. Keep the first copy received.
-#}
select *
from {{ ref('int_events__validated') }}
where quarantine_reason is null
qualify row_number() over (partition by event_id order by server_ts, ingest_date) = 1
