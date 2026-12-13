{#-
  One row per raw event as received, with the nested envelope flattened.

  - Only partitions up to var('ingest_through') count as landed. The filter is on the partition
    column, so DuckDB skips the other folders entirely (partition pruning).
  - event_at: the client clock is right most of the time, but some devices report 1970 or years in
    the future. Use the client time when it is within 7 days before (offline uploads) and 5 minutes
    after the server time; otherwise fall back to the server time.
-#}
with source as (
    select * from {{ source('raw_events', 'events') }}
    where ingest_date <= cast('{{ var("ingest_through") }}' as date)
),

flattened as (
    select
        event_id,
        event_name,
        user_id,
        client_ts,
        server_ts,
        ingest_date,
        context.platform                        as platform,
        context.app_version                     as app_version,
        context.country                         as country,
        experiments,
        properties,
        case
            when client_ts is not null
             and epoch_ms(client_ts) between server_ts - interval 7 day and server_ts + interval 5 minute
                then epoch_ms(client_ts)
            else server_ts
        end                                     as event_at,
        not (
            client_ts is not null
            and epoch_ms(client_ts) between server_ts - interval 7 day and server_ts + interval 5 minute
        )                                       as used_server_time
    from source
)

select
    *,
    cast(event_at as date) as event_date
from flattened
