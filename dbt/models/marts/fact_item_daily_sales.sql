{#-
    Aggregate from the lifecycle: realm × item variant × day of closing. Estimated sales are auctions closed as
    likely_sold; sell-through = sold / (sold + expired). Ambiguous closings (missed snapshots, unresolved
    MEDIUM) and likely cancellations are counted separately and excluded from both. Incremental: recomputes
    every closing day with lifecycle rows changed since its last run.
-#}
{{
    config(
        materialized='incremental',
        unique_key=['realm_key', 'item_variant_key', 'date_key'],
        incremental_strategy='delete+insert',
        indexes=[{'columns': ['realm_key', 'item_variant_key', 'date_key'], 'unique': True}, {'columns': ['date_key']}, {'columns': ['loaded_through']}],
    )
}}

{#- Oldest closing day among lifecycle rows this model has not processed yet. -#}
{% set recompute_from = changed_start_literal(ref('int_auction_lifecycle'), "u.closed_ts at time zone 'UTC'", 'date') %}

with closed as (
    select *, (closed_ts at time zone 'UTC')::date as sales_date
    from {{ ref('int_auction_lifecycle') }}
    where closed_ts is not null and closed_ts >= {{ recompute_from }}
),

daily as (
    select
        connected_realm_id,
        item_variant_key,
        sales_date,
        min(item_id) as item_id,
        coalesce(sum(quantity) filter (where outcome = 'likely_sold'), 0) as est_units_sold,
        coalesce(sum(quantity) filter (where outcome = 'likely_expired'), 0) as units_expired,
        coalesce(sum(quantity) filter (where outcome = 'ambiguous'), 0) as units_ambiguous,
        coalesce(sum(quantity) filter (where outcome = 'likely_cancelled'), 0) as units_cancelled,
        coalesce(sum(unit_buyout_gold * quantity) filter (where outcome = 'likely_sold'), 0) as est_turnover_gold,
        avg(hours_to_close) filter (where outcome = 'likely_sold') as avg_hours_to_sell,
        percentile_cont(0.5) within group (order by unit_buyout_gold) filter (where outcome = 'likely_sold')
            as median_sale_price_gold
    from closed
    group by 1, 2, 3
)

select
    d.connected_realm_id as realm_key,
    d.item_variant_key,
    {{ item_key('di') }} as item_key,
    to_char(d.sales_date, 'YYYYMMDD')::int as date_key,
    d.sales_date,
    d.item_id,
    d.est_units_sold,
    d.units_expired,
    d.units_ambiguous,
    d.units_cancelled,
    case when d.est_units_sold + d.units_expired > 0
        then d.est_units_sold::numeric / (d.est_units_sold + d.units_expired) end as sell_through_rate,
    d.est_turnover_gold,
    case when d.est_units_sold > 0 then d.est_turnover_gold / d.est_units_sold end as avg_sale_price_gold,
    d.median_sale_price_gold,
    d.avg_hours_to_sell,
    {{ current_loaded_through() }} as loaded_through
from daily d
{{ join_item_version('di', 'd.item_id', 'd.sales_date::timestamptz') }}
