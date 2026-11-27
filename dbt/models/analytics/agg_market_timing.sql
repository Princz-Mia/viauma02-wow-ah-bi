{#-
    Market timing (Q3): when are prices low (buy) or high (sell), and when do items sell?

    Price index = an item's median asking price in an hour / its median over the same UTC day, so the daily
    price trend cancels out and only the intraday pattern remains. Averaged over liquid items (commodities with
    ≥ 20 listings, realm variants with ≥ 5 listings in the hour) per market × weekday × hour (UTC).
    Sales = likely_sold auctions closed in that hour (realm markets only), averaged over the days observed.
    `weeks_observed` says how many values each cell rests on.
-#}
with commodity_hours as (
    select item_id::text as item, null::integer as realm_key, snapshot_hour, median_unit_price_gold as price
    from {{ ref('int_commodity_hourly') }}
    where listings >= 20
),

realm_hours as (
    select item_variant_key as item, connected_realm_id as realm_key, snapshot_hour, median_unit_buyout_gold as price
    from {{ ref('int_realm_listings_hourly') }}
    where listings >= 5
),

hours as (
    select *, (snapshot_hour at time zone 'UTC')::date as price_date
    from (select * from commodity_hours union all select * from realm_hours) u
),

daily_median as (
    select realm_key, item, price_date, percentile_cont(0.5) within group (order by price) as day_price
    from hours
    group by 1, 2, 3
),

price_cells as (
    select
        h.realm_key,
        extract(isodow from h.snapshot_hour at time zone 'UTC')::int as iso_weekday,
        extract(hour from h.snapshot_hour at time zone 'UTC')::int as hour_utc,
        avg(h.price / d.day_price) as avg_price_index,
        count(*) as item_hours,
        count(distinct date_trunc('week', h.snapshot_hour)) as weeks_observed
    from hours h
    join daily_median d
        on d.item = h.item and d.price_date = h.price_date and d.realm_key is not distinct from h.realm_key
    where d.day_price > 0
    group by 1, 2, 3
),

sales_cells as (
    select
        connected_realm_id as realm_key,
        extract(isodow from closed_ts at time zone 'UTC')::int as iso_weekday,
        extract(hour from closed_ts at time zone 'UTC')::int as hour_utc,
        sum(quantity)::numeric / count(distinct date_trunc('day', closed_ts)) as avg_units_sold,
        sum(unit_buyout_gold * quantity) / count(distinct date_trunc('day', closed_ts)) as avg_turnover_gold
    from {{ ref('int_auction_lifecycle') }}
    where outcome = 'likely_sold'
    group by 1, 2, 3
)

select
    coalesce(r.realm_name, 'Commodities (EU)') as market,
    p.realm_key,
    p.iso_weekday,
    p.hour_utc as hour_key,
    p.avg_price_index,
    p.item_hours,
    p.weeks_observed,
    s.avg_units_sold,
    s.avg_turnover_gold
from price_cells p
left join {{ ref('dim_realm') }} r on r.realm_key = p.realm_key
left join sales_cells s
    on s.realm_key = p.realm_key and s.iso_weekday = p.iso_weekday and s.hour_utc = p.hour_utc
