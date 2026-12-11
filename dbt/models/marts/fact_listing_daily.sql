{#-
    Periodic snapshot, daily: realm × item variant × day. Aggregates the hourly listing statistics (supply and
    asking prices) and counts new listings from the lifecycle. Incremental: recomputes every day touched by
    hourly rows that changed since its last run.
-#}
{{
    config(
        materialized='incremental',
        unique_key=['realm_key', 'item_variant_key', 'date_key'],
        incremental_strategy='delete+insert',
        indexes=[{'columns': ['realm_key', 'item_variant_key', 'date_key'], 'unique': True}, {'columns': ['date_key']}, {'columns': ['loaded_through']}],
    )
}}

{#- Oldest UTC day touched by hourly rows this model has not processed yet. -#}
{% set recompute_from = changed_start_literal(ref('int_realm_listings_hourly'), "u.snapshot_hour at time zone 'UTC'", 'date') %}

with recompute_from as (
    select {{ recompute_from }} as day
),

hourly as (
    select *
    from {{ ref('int_realm_listings_hourly') }}
    where snapshot_hour >= {{ recompute_from }}
),

new_listings as (
    select
        connected_realm_id,
        item_variant_key,
        (first_seen_ts at time zone 'UTC')::date as listing_date,
        count(*) as new_listings
    from {{ ref('int_auction_lifecycle') }}
    where not is_left_censored
      and first_seen_ts >= {{ recompute_from }}
    group by 1, 2, 3
),

daily as (
    select
        connected_realm_id,
        item_variant_key,
        (snapshot_hour at time zone 'UTC')::date as listing_date,
        min(item_id) as item_id,
        count(*) as hours_listed,
        avg(listings) as avg_listings,
        max(listings) as max_listings,
        avg(total_quantity) as avg_quantity,
        min(min_unit_buyout_gold) as min_unit_buyout_gold,
        avg(p25_unit_buyout_gold) as avg_p25_unit_buyout_gold,
        percentile_cont(0.5) within group (order by median_unit_buyout_gold) as median_unit_buyout_gold,
        avg(listed_value_gold) as avg_listed_value_gold
    from hourly
    group by 1, 2, 3
)

select
    d.connected_realm_id as realm_key,
    d.item_variant_key,
    {{ item_key('di') }} as item_key,
    to_char(d.listing_date, 'YYYYMMDD')::int as date_key,
    d.listing_date,
    d.item_id,
    d.hours_listed,
    d.avg_listings,
    d.max_listings,
    d.avg_quantity,
    d.min_unit_buyout_gold,
    d.avg_p25_unit_buyout_gold,
    d.median_unit_buyout_gold,
    d.avg_listed_value_gold,
    coalesce(n.new_listings, 0) as new_listings,
    {{ current_loaded_through() }} as loaded_through
from daily d
left join new_listings n using (connected_realm_id, item_variant_key, listing_date)
{{ join_item_version('di', 'd.item_id', 'd.listing_date::timestamptz') }}
