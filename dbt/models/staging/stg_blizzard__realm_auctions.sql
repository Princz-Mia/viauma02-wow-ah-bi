{#-
    One row per auction per connected-realm snapshot. Realm listings have quantity 1 in practice, but the unit
    price is still derived from buyout / quantity. `bonus_lists_json` is kept as received so that downstream
    models can compute the variant key once per group instead of once per row (see macros/item_variant.sql).
-#}
select
    snapshot_id,
    source_system,
    snapshot_ts,
    date_trunc('hour', snapshot_ts) as snapshot_hour,
    connected_realm_id,
    auction_id,
    item_id,
    item_context,
    bonus_lists as bonus_lists_json,
    {{ sorted_bonus_ids('bonus_lists') }} as bonus_ids,
    pet_species_id,
    pet_level,
    pet_quality_id,
    pet_breed_id,
    {{ item_variant_key('item_id', sorted_bonus_ids('bonus_lists'), 'pet_species_id', 'pet_quality_id', 'pet_level') }}
        as item_variant_key,
    quantity,
    {{ copper_to_gold('buyout') }} as buyout_gold,
    {{ copper_to_gold('bid') }} as bid_gold,
    {{ copper_to_gold('buyout') }} / nullif(quantity, 0) as unit_buyout_gold,
    time_left,
    case time_left when 'SHORT' then 1 when 'MEDIUM' then 2 when 'LONG' then 3 when 'VERY_LONG' then 4 end
        as time_left_rank,
    fetched_at
from {{ source('raw', 'realm_auctions') }}
