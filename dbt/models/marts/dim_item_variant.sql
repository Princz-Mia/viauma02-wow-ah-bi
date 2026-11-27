{#-
    Item variants traded on the realm markets: item id + sorted bonus ids (+ battle pet species / quality /
    level band). The label shows the item name and, for variants, the bonus ids or pet attributes.
    Carries the current item's class / subclass / name, so the realm facts get the drill-down hierarchy
    class → subclass → item → variant from this one dimension (no ambiguous paths in Power BI).
-#}
with variants as (
    select distinct on (item_variant_key)
        item_variant_key,
        item_id,
        bonus_ids,
        pet_species_id,
        pet_quality_id,
        case when pet_level is null then null when pet_level >= 25 then '25' else '1-24' end as pet_level_band
    from {{ ref('int_auction_lifecycle') }}
    order by item_variant_key, last_seen_ts desc
)

select
    v.item_variant_key,
    v.item_id,
    coalesce(i.item_key, '{{ var("unknown_item_key", "unknown") }}') as item_key,
    v.bonus_ids,
    coalesce(array_length(v.bonus_ids, 1), 0) as bonus_count,
    v.pet_species_id,
    v.pet_quality_id,
    v.pet_level_band,
    coalesce(i.item_class, 'Unknown') as item_class,
    coalesce(i.item_subclass, 'Unknown') as item_subclass,
    coalesce(i.item_name, 'Unknown item ' || v.item_id) as item_name,
    i.quality,
    i.icon_url,
    coalesce(i.item_name, 'Unknown item ' || v.item_id)
        || case
            when v.pet_species_id is not null
                then ' (pet ' || v.pet_species_id || ', q' || coalesce(v.pet_quality_id::text, '?')
                     || ', L' || v.pet_level_band || ')'
            when v.bonus_ids is not null then ' [' || array_to_string(v.bonus_ids, '/') || ']'
            else ''
        end as variant_label
from variants v
left join {{ ref('dim_item') }} i on i.item_id = v.item_id and i.is_current
