-- Every lifecycle milestone (first seen, last seen, closed) is the time of a captured snapshot of that realm:
-- no event can exist for a realm and hour without a snapshot.
-- Raw snapshots are kept for 30 days (maintenance job) while the lifecycle keeps its full history, so only
-- milestones inside the retained period of each realm can be checked.
with milestones as (
    select connected_realm_id, first_seen_ts as ts from {{ ref('int_auction_lifecycle') }}
    union
    select connected_realm_id, last_seen_ts from {{ ref('int_auction_lifecycle') }}
    union
    select connected_realm_id, closed_ts from {{ ref('int_auction_lifecycle') }} where closed_ts is not null
),

retained as (
    select connected_realm_id, min(snapshot_ts) as first_retained_ts
    from {{ ref('int_realm_snapshots') }}
    group by connected_realm_id
)

select m.*
from milestones m
join retained r on r.connected_realm_id = m.connected_realm_id and m.ts >= r.first_retained_ts
left join {{ ref('int_realm_snapshots') }} s
    on s.connected_realm_id = m.connected_realm_id and s.snapshot_ts = m.ts
where s.snapshot_ts is null
