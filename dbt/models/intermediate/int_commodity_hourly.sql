{#-
    Region-wide commodity statistics per item × hour, from the latest commodity snapshot of each hour.
    Percentiles are quantity-weighted: the price at which the cumulative listed quantity reaches p % of the total.
    Incremental: recomputes the last `listing_window_hours` (default 3) hours each run, plus any hour that
    arrived late (macros/incremental_windows.sql); idempotent.
-#}
{{
    config(
        materialized='incremental',
        unique_key=['item_id', 'snapshot_hour'],
        incremental_strategy='delete+insert',
        indexes=[{'columns': ['item_id', 'snapshot_hour'], 'unique': True}, {'columns': ['snapshot_hour']}, {'columns': ['loaded_through']}],
    )
}}

{% set window_hours = var('listing_window_hours', 3) %}
{% set window_start = window_start_literal('snapshot_hour', window_hours, snapshot_filter="source_kind = 'commodities'") %}

with window_start as (
    select {{ window_start }} as ts
),

hour_snapshots as (
    select distinct on (snapshot_hour) snapshot_id, snapshot_ts, snapshot_hour
    from {{ ref('stg_blizzard__snapshots') }}
    where source_kind = 'commodities' and snapshot_ts >= {{ window_start }}
    order by snapshot_hour, snapshot_ts desc
),

listings as (
    select
        date_trunc('hour', c.snapshot_ts) as snapshot_hour,
        c.item_id,
        c.quantity,
        c.unit_price_gold,
        -- Running total of the quantity from the cheapest listing up: the p-th percentile is the first price
        -- at which this reaches p % of the item's listed quantity.
        sum(c.quantity) over (
            partition by date_trunc('hour', c.snapshot_ts), c.item_id
            order by c.unit_price_gold, c.auction_id
            rows between unbounded preceding and current row
        ) as cumulative_quantity,
        sum(c.quantity) over (partition by date_trunc('hour', c.snapshot_ts), c.item_id) as item_quantity
    from {{ ref('stg_blizzard__commodity_auctions') }} c
    where c.snapshot_id in (select snapshot_id from hour_snapshots)
      and c.snapshot_ts >= {{ window_start }}
)

select
    item_id,
    snapshot_hour,
    count(*) as listings,
    sum(quantity) as total_quantity,
    min(unit_price_gold) as min_unit_price_gold,
    min(unit_price_gold) filter (where cumulative_quantity >= 0.10 * item_quantity) as p10_unit_price_gold,
    min(unit_price_gold) filter (where cumulative_quantity >= 0.25 * item_quantity) as p25_unit_price_gold,
    min(unit_price_gold) filter (where cumulative_quantity >= 0.50 * item_quantity) as median_unit_price_gold,
    sum(quantity * unit_price_gold) / nullif(sum(quantity), 0) as avg_unit_price_gold,
    sum(quantity * unit_price_gold) as listed_value_gold,
    {{ current_loaded_through() }} as loaded_through
from listings
group by item_id, snapshot_hour
