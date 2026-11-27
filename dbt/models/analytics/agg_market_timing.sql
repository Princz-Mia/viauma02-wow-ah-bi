{#-
    Market timing (Q3): when are prices low (buy) or high (sell), and when do items sell?

    Price index = an item's median asking price in an hour / its mean over the 24 hours centred on that hour,
    so the price trend across the week cancels out and only the intraday pattern remains. Per market × weekday
    × hour (UTC): the mean index over liquid items (commodities with ≥ 20 listings, realm variants with ≥ 5
    listings in the hour); ratios outside 0.5–2 are discarded as outliers. The median is reported too, but
    most prices do not move within a day, so it is mostly exactly 1. `relative_price_index` centres each
    market on its own average (1.02 = 2 % dearer than usual at that weekday and hour).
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

item_hours as (
    -- Reference price: the item's mean over the 24 hours centred on this hour. A same-day median would turn
    -- the price trend across the week into a fake intraday pattern (dear at 00:00, cheap at 23:00).
    select
        *,
        avg(price) over (
            partition by realm_key, item order by snapshot_hour
            range between interval '12 hours' preceding and interval '12 hours' following
        ) as reference_price
    from (select * from commodity_hours union all select * from realm_hours) u
),

price_cells as (
    select
        realm_key,
        extract(isodow from snapshot_hour at time zone 'UTC')::int as iso_weekday,
        extract(hour from snapshot_hour at time zone 'UTC')::int as hour_utc,
        avg(price / reference_price) as avg_price_index,
        percentile_cont(0.5) within group (order by price / reference_price) as median_price_index,
        count(*) as item_hours,
        count(distinct date_trunc('week', snapshot_hour)) as weeks_observed
    from item_hours
    where reference_price > 0
      -- single absurd listings of illiquid items would dominate; moves beyond 2x are not intraday price moves
      and price / reference_price between 0.5 and 2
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
    p.avg_price_index / avg(p.avg_price_index) over (partition by p.realm_key) as relative_price_index,
    p.median_price_index,
    p.item_hours,
    p.weeks_observed,
    s.avg_units_sold,
    s.avg_turnover_gold
from price_cells p
left join {{ ref('dim_realm') }} r on r.realm_key = p.realm_key
left join sales_cells s
    on s.realm_key = p.realm_key and s.iso_weekday = p.iso_weekday and s.hour_utc = p.hour_utc
