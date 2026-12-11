{#-
    Periodic snapshot: commodity item × hour (region-wide market), with the change in listed quantity against
    the previous captured hour. Incremental: recomputes the hours whose statistics changed since its last run
    (plus one hour of look-back for the lag).
-#}
{{
    config(
        materialized='incremental',
        unique_key=['item_id', 'snapshot_hour'],
        incremental_strategy='delete+insert',
        indexes=[{'columns': ['item_id', 'snapshot_hour'], 'unique': True}, {'columns': ['date_key']}, {'columns': ['loaded_through']}],
    )
}}

{% set recompute_from = changed_start_literal(ref('int_commodity_hourly'), 'u.snapshot_hour') %}

with hourly as (
    select
        *,
        lag(total_quantity) over (partition by item_id order by snapshot_hour) as prev_total_quantity,
        lag(snapshot_hour) over (partition by item_id order by snapshot_hour) as prev_snapshot_hour
    from {{ ref('int_commodity_hourly') }}
    -- One extra hour so the first recomputed hour still has its predecessor for the quantity change.
    where snapshot_hour >= {{ recompute_from }} - interval '1 hour'
)

select
    h.item_id,
    h.snapshot_hour,
    {{ item_key('di') }} as item_key,
    {{ date_key('h.snapshot_hour') }} as date_key,
    extract(hour from h.snapshot_hour at time zone 'UTC')::int as hour_key,
    h.listings,
    h.total_quantity,
    h.min_unit_price_gold,
    h.p10_unit_price_gold,
    h.p25_unit_price_gold,
    h.median_unit_price_gold,
    h.avg_unit_price_gold,
    h.listed_value_gold,
    case when h.prev_snapshot_hour = h.snapshot_hour - interval '1 hour'
        then h.total_quantity - h.prev_total_quantity end as quantity_change,
    {{ current_loaded_through() }} as loaded_through
from hourly h
{{ join_item_version('di', 'h.item_id', 'h.snapshot_hour') }}
where h.snapshot_hour >= {{ recompute_from }}
