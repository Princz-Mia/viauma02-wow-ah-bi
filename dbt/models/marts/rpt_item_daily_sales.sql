-- Power BI view of fact_item_daily_sales: only the columns the report uses, integer keys only.
{{ config(materialized='view') }}

select
    realm_key,
    item_variant_key,
    date_key,
    est_units_sold,
    units_expired,
    units_cancelled,
    est_turnover_gold,
    median_sale_price_gold,
    avg_hours_to_sell
from {{ ref('fact_item_daily_sales') }}
