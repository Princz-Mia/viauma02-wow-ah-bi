{#-
    Listing statistics per connected realm × item variant × hour, from the latest snapshot of each realm-hour.
    Realm listings have quantity 1, so plain percentiles equal quantity-weighted ones.
    Incremental: recomputes the last `listing_window_hours` (default 3) hours each run, plus any hour that
    arrived late (macros/incremental_windows.sql); idempotent.
-#}
{{
    config(
        materialized='incremental',
        unique_key=['connected_realm_id', 'item_variant_key', 'snapshot_hour'],
        incremental_strategy='delete+insert',
        indexes=[
            {'columns': ['connected_realm_id', 'item_variant_key', 'snapshot_hour'], 'unique': True},
            {'columns': ['snapshot_hour']},
            {'columns': ['loaded_through']},
        ],
    )
}}

{% set window_hours = var('listing_window_hours', 3) %}
{% set window_start = window_start_literal('snapshot_hour', window_hours, snapshot_filter="source_kind = 'realm'") %}

with window_start as (
    select {{ window_start }} as ts
),

hour_snapshots as (
    -- One snapshot per realm and hour: the latest one.
    select distinct on (connected_realm_id, snapshot_hour)
        connected_realm_id, snapshot_id, snapshot_ts, snapshot_hour
    from {{ ref('int_realm_snapshots') }}
    where snapshot_ts >= {{ window_start }}
    order by connected_realm_id, snapshot_hour, snapshot_ts desc
),

listings as (
    select
        a.connected_realm_id,
        date_trunc('hour', a.snapshot_ts) as snapshot_hour,
        a.auction_id,
        a.item_id,
        coalesce(a.bonus_lists_json, '') as bonus_lists_json,
        a.pet_species_id,
        a.pet_quality_id,
        a.pet_level,
        a.quantity,
        a.unit_buyout_gold,
        a.buyout_gold
    from {{ ref('stg_blizzard__realm_auctions') }} a
    -- A semi-join: a join to the calendar view made PostgreSQL rescan the auctions per snapshot (80x slower).
    where a.snapshot_id in (select snapshot_id from hour_snapshots)
      and a.snapshot_ts >= {{ window_start }}
),

bonus_variants as (
    -- Sort each distinct bonus list once, not once per row.
    select bonus_lists_json, {{ sorted_bonus_ids("nullif(bonus_lists_json, '')") }} as bonus_ids
    from (select distinct bonus_lists_json from listings) d
),

keyed as (
    select
        l.*,
        {{ item_variant_key('l.item_id', 'b.bonus_ids', 'l.pet_species_id', 'l.pet_quality_id', 'l.pet_level') }}
            as item_variant_key
    from listings l
    join bonus_variants b using (bonus_lists_json)
)

select
    connected_realm_id,
    item_variant_key,
    snapshot_hour,
    min(item_id) as item_id,
    count(*) as listings,
    sum(quantity) as total_quantity,
    min(unit_buyout_gold) as min_unit_buyout_gold,
    percentile_cont(0.10) within group (order by unit_buyout_gold) as p10_unit_buyout_gold,
    percentile_cont(0.25) within group (order by unit_buyout_gold) as p25_unit_buyout_gold,
    percentile_cont(0.50) within group (order by unit_buyout_gold) as median_unit_buyout_gold,
    sum(buyout_gold) as listed_value_gold,
    {{ current_loaded_through() }} as loaded_through
from keyed
group by connected_realm_id, item_variant_key, snapshot_hour
