-- Item details (latest fetch). Items the API no longer serves are kept with found = false.
select
    item_id,
    found,
    coalesce(name, 'Unknown item ' || item_id) as item_name,
    quality,
    item_level,
    required_level,
    item_class_id,
    item_class_name,
    item_subclass_id,
    item_subclass_name,
    inventory_type,
    binding,
    {{ copper_to_gold('purchase_price') }} as vendor_buy_price_gold,
    {{ copper_to_gold('sell_price') }} as vendor_sell_price_gold,
    max_count,
    is_equippable,
    is_stackable,
    icon_url,
    fetched_at
from {{ source('raw', 'items') }}
