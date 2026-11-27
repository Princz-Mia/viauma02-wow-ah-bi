{#-
    Coverage of hourly snapshots per auction source: for every hour since the first snapshot, whether the source
    was captured live, only via the archive drop, or is missing. WoW Token updates are irregular and excluded.
-#}
with snapshots as (
    select * from {{ ref('stg_blizzard__snapshots') }} where source_kind <> 'token'
),

hours as (
    select generate_series(
        (select min(snapshot_hour) from snapshots),
        date_trunc('hour', now()) - interval '1 hour',
        interval '1 hour'
    ) as snapshot_hour
),

sources as (
    select distinct source, source_kind, connected_realm_id from snapshots
),

per_hour as (
    select
        snapshot_hour,
        source,
        count(*) as snapshot_count,
        bool_or(source_system = 'live') as has_live,
        bool_or(source_system = 'archive') as has_archive,
        sum(row_count) as row_count
    from snapshots
    group by snapshot_hour, source
)

select
    h.snapshot_hour,
    s.source,
    s.source_kind,
    s.connected_realm_id,
    coalesce(p.snapshot_count, 0) as snapshot_count,
    case
        when p.has_live then 'live'
        when p.has_archive then 'archive'
        else 'missing'
    end as coverage_status,
    coalesce(p.row_count, 0) as row_count
from hours h
cross join sources s
left join per_hour p on p.snapshot_hour = h.snapshot_hour and p.source = s.source
