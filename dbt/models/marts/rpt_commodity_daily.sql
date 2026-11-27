{#-
    Power BI view of the commodity market per item and day (from fact_commodity_hourly, 5 M hourly rows →
    about 250 k daily rows). The hourly pattern is in analytics.agg_market_timing.
-#}
{{ config(materialized='view') }}

select
    item_key,
    date_key,
    min(item_id) as item_id,
    min(min_unit_price_gold) as min_unit_price_gold,
    avg(median_unit_price_gold) as avg_median_unit_price_gold,
    avg(total_quantity) as avg_quantity,
    avg(listings) as avg_listings,
    count(*) as hours_observed
from {{ ref('fact_commodity_hourly') }}
group by item_key, date_key
