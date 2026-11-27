{#-
    Ordered snapshot calendar per connected realm: each snapshot with its previous and next snapshot time and
    the gap to them. Drives the auction lifecycle (an auction is closed when the next snapshot lacks it) and
    gap detection.
-#}
-- A view: always in step with the snapshot registry, so no model ever sees a stale calendar.
{{ config(materialized='view') }}

select
    connected_realm_id,
    snapshot_id,
    snapshot_ts,
    snapshot_hour,
    row_count,
    load_id,
    lag(snapshot_ts) over w as prev_snapshot_ts,
    lead(snapshot_ts) over w as next_snapshot_ts,
    lead(snapshot_ts) over w - snapshot_ts as gap_to_next,
    snapshot_ts = min(snapshot_ts) over (partition by connected_realm_id) as is_first_snapshot
from {{ ref('stg_blizzard__snapshots') }}
where source_kind = 'realm'
window w as (partition by connected_realm_id order by snapshot_ts)
