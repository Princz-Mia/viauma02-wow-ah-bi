{#-
    Weekly reset effect (Q3): price index by hours since the EU weekly reset (Wednesday 04:00 UTC).
    Index = commodity median price in the hour / the item's median over the whole WoW week (reset to reset),
    over liquid commodities (≥ 20 listings); ratios outside 0.5–2 are discarded as outliers. Only (nearly)
    complete WoW weeks are used.
-#}
{#- date_trunc('week') snaps to Monday 00:00; shifting by 2 days + 4 hours moves that to Wednesday 04:00. -#}
{% set offset_hours = 2 * 24 + var('weekly_reset_hour_utc') %}

with hourly as (
    select
        item_id,
        snapshot_hour,
        median_unit_price_gold as price,
        -- WoW week start: the latest Wednesday 04:00 UTC at or before the hour.
        date_trunc('week', snapshot_hour - interval '{{ offset_hours }} hours')
            + interval '{{ offset_hours }} hours' as wow_week_start
    from {{ ref('int_commodity_hourly') }}
    where listings >= 20
),

complete_weeks as (
    select wow_week_start
    from hourly
    group by 1
    having count(distinct snapshot_hour) >= 160
),

weekly_median as (
    select item_id, wow_week_start, percentile_cont(0.5) within group (order by price) as week_price
    from hourly
    join complete_weeks using (wow_week_start)
    group by 1, 2
),

indexed as (
    select
        h.wow_week_start,
        (extract(epoch from h.snapshot_hour - h.wow_week_start) / 3600)::int as hours_since_reset,
        h.price / w.week_price as price_index
    from hourly h
    join weekly_median w using (item_id, wow_week_start)
    where w.week_price > 0 and h.price / w.week_price between 0.5 and 2
)

select
    hours_since_reset,
    hours_since_reset / 24 as days_since_reset,
    avg(price_index) as avg_price_index,
    avg(price_index) / avg(avg(price_index)) over () as relative_price_index,
    percentile_cont(0.5) within group (order by price_index) as median_price_index,
    count(*) as item_hours,
    count(distinct wow_week_start) as weeks_observed
from indexed
group by 1, 2
