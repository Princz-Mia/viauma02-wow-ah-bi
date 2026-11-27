{#-
    Power BI view of fact_arbitrage_opportunity: the last 14 as-of days, the cheapest buy realm per variant and
    sell realm, a real sale price (no fallback to asks) and at least 3 observed sales in 7 days (about 65 k
    rows instead of 3 M). The what-if sliders filter further; `passes_filters` marks the default thresholds.
-#}
{{ config(materialized='view') }}

select
    date_key,
    as_of_date,
    item_variant_key,
    buy_realm_key,
    sell_realm_key,
    buy_price_gold,
    sell_price_gold,
    net_margin_gold,
    net_margin_pct,
    net_margin_huf,
    liquidity_units_per_day,
    sales_observed_7d,
    competition_listings,
    expected_days_to_sell,
    volatility,
    score,
    passes_filters
from {{ ref('fact_arbitrage_opportunity') }}
where as_of_date >= current_date - 14
  and is_best_buy_realm
  and not is_sell_price_fallback
  and sales_observed_7d >= 3
