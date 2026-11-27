-- One row per WoW Token index update (EU). Several fetches of the same update share one snapshot id.
select
    snapshot_id,
    source_system,
    snapshot_ts as price_updated_ts,
    date_trunc('hour', snapshot_ts) as price_hour,
    {{ copper_to_gold('price') }} as token_price_gold,
    fetched_at
from (
    select
        *,
        row_number() over (partition by snapshot_id order by (source_system = 'live') desc, fetched_at) as copy_rank
    from {{ source('raw', 'token_price') }}
) ranked
where copy_rank = 1
