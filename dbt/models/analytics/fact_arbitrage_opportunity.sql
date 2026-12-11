{#-
    Cross-realm arbitrage (Q1), one row per as-of day × item variant × buy realm A × sell realm B (A ≠ B):

      buy_price_A          lowest current unit buyout on A (latest hour of the day)
      sell_price_B         median price of likely_sold auctions on B over the last 7 days
                           (fallback: p25 of current asks on B, flagged low confidence)
      net_margin           sell_price_B × (1 − 5 % AH cut) − buy_price_A
      liquidity_B          estimated units sold per day on B (7-day average)
      competition_B        current listings on B
      volatility_B         coefficient of variation of the daily median sale price on B (7 days)
      score                net_margin × min(liquidity_B, cap) / (1 + volatility_B)
      expected_days_to_sell  competition_B / max(liquidity_B, 0.1)
      net_margin_huf       net_margin × HUF per gold (fact_gold_value_daily)

    Assumptions: the deposit is ignored, buyers do not compete for the same listing, items can be moved between
    realms (Warband bank). Thresholds are dbt vars (dbt_project.yml). Incremental by as-of day.
-#}
{{
    config(
        materialized='incremental',
        unique_key=['as_of_date', 'item_variant_key', 'buy_realm_key', 'sell_realm_key'],
        incremental_strategy='delete+insert',
        indexes=[{'columns': ['as_of_date', 'score']}],
    )
}}

{% set ah_cut = var('ah_cut', 0.05) %}
{% set liquidity_cap = var('arbitrage_liquidity_cap', 5) %}

with as_of_days as (
    -- The sell side needs 7 days of sales history, so the first week of data gives no as-of days.
    select distinct listing_date as as_of_date
    from {{ ref('fact_listing_daily') }}
    where listing_date >= (select min(listing_date) + 7 from {{ ref('fact_listing_daily') }})
    {% if is_incremental() %}
        and listing_date >= {{ changed_start_literal(ref('fact_listing_daily'), 'u.listing_date', 'date') }}
    {% endif %}
),

latest_hour as (
    -- Last captured hour of each as-of day per realm.
    select d.as_of_date, h.connected_realm_id, max(h.snapshot_hour) as snapshot_hour
    from as_of_days d
    join {{ ref('int_realm_listings_hourly') }} h
        on h.snapshot_hour >= d.as_of_date and h.snapshot_hour < d.as_of_date + 1
    group by 1, 2
),

current_asks as (
    select
        lh.as_of_date,
        h.connected_realm_id,
        h.item_variant_key,
        h.item_id,
        h.min_unit_buyout_gold,
        h.p25_unit_buyout_gold,
        h.listings
    from latest_hour lh
    join {{ ref('int_realm_listings_hourly') }} h
        on h.connected_realm_id = lh.connected_realm_id and h.snapshot_hour = lh.snapshot_hour
),

sales_7d as (
    select
        d.as_of_date,
        s.realm_key as connected_realm_id,
        s.item_variant_key,
        sum(s.est_units_sold) / 7.0 as units_sold_per_day,
        sum(s.est_units_sold) as units_sold_7d,
        stddev_samp(s.median_sale_price_gold) / nullif(avg(s.median_sale_price_gold), 0) as volatility
    from as_of_days d
    join {{ ref('fact_item_daily_sales') }} s
        on s.sales_date > d.as_of_date - 7 and s.sales_date <= d.as_of_date
    group by 1, 2, 3
),

sale_prices_7d as (
    select
        d.as_of_date,
        l.connected_realm_id,
        l.item_variant_key,
        percentile_cont(0.5) within group (order by l.unit_buyout_gold) as median_sale_price_gold
    from as_of_days d
    join {{ ref('int_auction_lifecycle') }} l
        on l.closed_ts > d.as_of_date - 7 and l.closed_ts < d.as_of_date + 1
    where l.outcome = 'likely_sold'
    group by 1, 2, 3
),

sell_side as (
    -- What the item is worth on the sell realm: what it actually sold for there, not what sellers ask.
    select
        a.as_of_date,
        a.connected_realm_id,
        a.item_variant_key,
        a.listings as competition,
        coalesce(p.median_sale_price_gold, a.p25_unit_buyout_gold) as sell_price_gold,
        p.median_sale_price_gold is null as is_sell_price_fallback,
        coalesce(s.units_sold_per_day, 0) as liquidity,
        coalesce(s.units_sold_7d, 0) as sales_observed_7d,
        coalesce(s.volatility, 0) as volatility
    from current_asks a
    left join sale_prices_7d p using (as_of_date, connected_realm_id, item_variant_key)
    left join sales_7d s using (as_of_date, connected_realm_id, item_variant_key)
),

pairs as (
    select
        b.as_of_date,
        b.item_variant_key,
        b.item_id,
        b.connected_realm_id as buy_realm_key,
        s.connected_realm_id as sell_realm_key,
        b.min_unit_buyout_gold as buy_price_gold,
        s.sell_price_gold,
        s.is_sell_price_fallback,
        s.liquidity,
        s.sales_observed_7d,
        s.competition,
        s.volatility,
        s.sell_price_gold * (1 - {{ ah_cut }}) - b.min_unit_buyout_gold as net_margin_gold
    from current_asks b
    join sell_side s
        on s.as_of_date = b.as_of_date
       and s.item_variant_key = b.item_variant_key
       and s.connected_realm_id <> b.connected_realm_id
    where b.min_unit_buyout_gold is not null
)

select
    p.as_of_date,
    to_char(p.as_of_date, 'YYYYMMDD')::int as date_key,
    p.item_variant_key,
    p.item_id,
    p.buy_realm_key,
    p.sell_realm_key,
    p.buy_price_gold,
    p.sell_price_gold,
    p.is_sell_price_fallback,
    p.net_margin_gold,
    p.net_margin_gold / nullif(p.buy_price_gold, 0) as net_margin_pct,
    p.liquidity as liquidity_units_per_day,
    p.sales_observed_7d,
    p.competition as competition_listings,
    p.volatility,
    p.net_margin_gold * least(p.liquidity, {{ liquidity_cap }}) / (1 + p.volatility) as score,
    p.competition / greatest(p.liquidity, 0.1) as expected_days_to_sell,
    p.net_margin_gold * g.huf_per_gold as net_margin_huf,
    -- The cheapest realm to buy from for this variant and sell realm (one row per opportunity in reports).
    row_number() over (
        partition by p.as_of_date, p.item_variant_key, p.sell_realm_key order by p.buy_price_gold, p.buy_realm_key
    ) = 1 as is_best_buy_realm,
    (
        p.net_margin_gold >= {{ var('arbitrage_min_margin_gold', 100) }}
        and p.net_margin_gold / nullif(p.buy_price_gold, 0) >= {{ var('arbitrage_min_margin_pct', 0.10) }}
        and p.liquidity >= {{ var('arbitrage_min_liquidity', 0.5) }}
        and p.competition / greatest(p.liquidity, 0.1) <= {{ var('arbitrage_max_days_to_sell', 7) }}
        and p.sales_observed_7d >= {{ var('arbitrage_min_sales', 3) }}
        and not p.is_sell_price_fallback
    ) as passes_filters,
    {{ current_loaded_through() }} as loaded_through
from pairs p
left join {{ ref('fact_gold_value_daily') }} g on g.calendar_date = p.as_of_date
where p.net_margin_gold > 0
