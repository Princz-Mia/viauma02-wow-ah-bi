-- One row per commodity auction per region snapshot. Commodities trade region-wide at a per-unit price.
select
    snapshot_id,
    source_system,
    snapshot_ts,
    date_trunc('hour', snapshot_ts) as snapshot_hour,
    auction_id,
    item_id,
    quantity,
    {{ copper_to_gold('unit_price') }} as unit_price_gold,
    {{ copper_to_gold('unit_price') }} * quantity as listing_value_gold,
    time_left,
    case time_left when 'SHORT' then 1 when 'MEDIUM' then 2 when 'LONG' then 3 when 'VERY_LONG' then 4 end
        as time_left_rank,
    fetched_at
from {{ source('raw', 'commodity_auctions') }}
