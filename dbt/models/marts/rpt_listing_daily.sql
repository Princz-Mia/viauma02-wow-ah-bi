{#-
    Power BI view of fact_listing_daily: only the columns the report uses, integer keys instead of timestamps,
    and only variants that sold at least once (variants never sold are not useful in the report).
-#}
{{ config(materialized='view') }}

select
    f.realm_key,
    f.item_variant_key,
    f.date_key,
    f.min_unit_buyout_gold,
    f.median_unit_buyout_gold,
    f.avg_listings,
    f.new_listings
from {{ ref('fact_listing_daily') }} f
where f.item_variant_key in (
    select item_variant_key from {{ ref('fact_item_daily_sales') }} where est_units_sold > 0
)
