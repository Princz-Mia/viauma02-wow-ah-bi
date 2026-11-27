-- An auction is first seen no later than it is last seen, and closed only after its last sighting.
select connected_realm_id, auction_id, first_seen_ts, last_seen_ts, closed_ts
from {{ ref('int_auction_lifecycle') }}
where first_seen_ts > last_seen_ts
   or closed_ts <= last_seen_ts
   or (closed_ts is null) <> (outcome = 'open')
