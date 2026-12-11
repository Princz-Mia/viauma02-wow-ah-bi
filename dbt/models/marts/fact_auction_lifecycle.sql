{#-
    Accumulating snapshot: one row per connected-realm auction with its milestones (first seen, last seen,
    closed) and the inferred outcome (see int_auction_lifecycle for the rules and their bias).
    Incremental: lifecycle rows that changed since its last run are replaced.
-#}
{{
    config(
        materialized='incremental',
        unique_key=['realm_key', 'auction_id'],
        incremental_strategy='delete+insert',
        indexes=[{'columns': ['realm_key', 'auction_id'], 'unique': True}, {'columns': ['closed_date_key']}, {'columns': ['loaded_through']}],
    )
}}

select
    l.connected_realm_id as realm_key,
    l.auction_id,
    l.item_variant_key,
    {{ item_key('di') }} as item_key,
    {{ date_key('l.first_seen_ts') }} as first_seen_date_key,
    extract(hour from l.first_seen_ts at time zone 'UTC')::int as first_seen_hour_key,
    case when l.closed_ts is not null then {{ date_key('l.closed_ts') }} end as closed_date_key,
    l.item_id,
    l.quantity,
    l.unit_buyout_gold,
    l.unit_buyout_gold * l.quantity as listing_value_gold,
    l.first_seen_ts,
    l.last_seen_ts,
    l.closed_ts,
    l.first_time_left,
    l.last_time_left,
    l.observed_hours,
    l.hours_to_close,
    l.outcome,
    l.outcome_confidence,
    l.is_left_censored,
    l.loaded_through
from {{ ref('int_auction_lifecycle') }} l
{{ join_item_version('di', 'l.item_id', 'l.first_seen_ts') }}
{% if is_incremental() %}
    where {{ changed_since_last_run('l') }}
{% endif %}
