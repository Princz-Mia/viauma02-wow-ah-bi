{#-
    Item dimension, SCD Type 2 (from the snap_items snapshot). The first version of every item is valid from
    1900-01-01, so facts older than the first item fetch still find it. Facts join on item_id and the version
    valid at the fact's time; Power BI relates facts to dim_item on item_key. Drill-down hierarchy:
    item class → item subclass → item. Item ids not (yet) fetched map to the "Unknown item" member.
-#}
{{ config(indexes=[{'columns': ['item_id', 'valid_from']}, {'columns': ['item_key'], 'unique': True}]) }}

with versions as (
    select
        *,
        row_number() over (partition by item_id order by dbt_valid_from) as version_number
    from {{ ref('snap_items') }}
)

select
    dbt_scd_id as item_key,
    item_id,
    item_name,
    initcap(lower(quality)) as quality,
    item_level,
    required_level,
    item_class_id,
    coalesce(item_class_name, 'Unknown') as item_class,
    item_subclass_id,
    coalesce(item_subclass_name, 'Unknown') as item_subclass,
    inventory_type,
    binding,
    vendor_buy_price_gold,
    vendor_sell_price_gold,
    is_stackable,
    is_equippable,
    icon_url,
    version_number,
    case when version_number = 1 then timestamptz '1900-01-01' else dbt_valid_from end as valid_from,
    coalesce(dbt_valid_to, timestamptz '9999-12-31') as valid_to,
    dbt_valid_to is null as is_current
from versions

union all

select
    '{{ var("unknown_item_key", "unknown") }}' as item_key,
    null::integer as item_id,
    'Unknown item' as item_name,
    null as quality,
    null::integer as item_level,
    null::integer as required_level,
    null::integer as item_class_id,
    'Unknown' as item_class,
    null::integer as item_subclass_id,
    'Unknown' as item_subclass,
    null as inventory_type,
    null as binding,
    null::numeric as vendor_buy_price_gold,
    null::numeric as vendor_sell_price_gold,
    null::boolean as is_stackable,
    null::boolean as is_equippable,
    null as icon_url,
    1 as version_number,
    timestamptz '1900-01-01' as valid_from,
    timestamptz '9999-12-31' as valid_to,
    true as is_current
