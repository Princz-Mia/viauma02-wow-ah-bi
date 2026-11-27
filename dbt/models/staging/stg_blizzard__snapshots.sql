-- Registry of loaded snapshots: one row per Blizzard snapshot, with the copy that won (live over archive).
select
    snapshot_id,
    source,
    case
        when source = 'commodities' then 'commodities'
        when source = 'token' then 'token'
        else 'realm'
    end as source_kind,
    source_system,
    snapshot_ts,
    date_trunc('hour', snapshot_ts) as snapshot_hour,
    fetched_at,
    extract(epoch from fetched_at - snapshot_ts) / 60.0 as fetch_delay_minutes,
    connected_realm_id,
    dataset,
    row_count,
    origin,
    origin_sha256,
    body_bytes,
    _dlt_load_id::numeric as load_id
from {{ source('raw', 'snapshots') }}
