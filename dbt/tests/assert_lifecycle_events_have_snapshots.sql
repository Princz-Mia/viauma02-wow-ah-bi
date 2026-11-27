-- Every lifecycle milestone (first seen, last seen, closed) is the time of a captured snapshot of that realm:
-- no event can exist for a realm and hour without a snapshot.
with milestones as (
    select connected_realm_id, first_seen_ts as ts from {{ ref('int_auction_lifecycle') }}
    union
    select connected_realm_id, last_seen_ts from {{ ref('int_auction_lifecycle') }}
    union
    select connected_realm_id, closed_ts from {{ ref('int_auction_lifecycle') }} where closed_ts is not null
)

select m.*
from milestones m
left join {{ ref('int_realm_snapshots') }} s
    on s.connected_realm_id = m.connected_realm_id and s.snapshot_ts = m.ts
where s.snapshot_ts is null
