{#-
    Auction lifecycle (accumulating snapshot state): one row per connected-realm auction.

    The API never reports sales. An auction is CLOSED when a later snapshot of its realm no longer contains it;
    the outcome is inferred from the time left at its last sighting (classification rules — the only place
    they are defined):

      gap between last sighting and next snapshot > 90 min      → ambiguous      0.3  (missed snapshots)
      last time_left LONG / VERY_LONG (≥ 2 h remaining)         → likely_sold    0.8
      last MEDIUM, one hour earlier LONG / VERY_LONG            → likely_sold    0.7
          (≥ 2 h left an hour ago ⇒ ≥ 1 h left at the last sighting ⇒ still listed at the next snapshot
           unless bought)
      last MEDIUM, one hour earlier MEDIUM                      → likely_expired 0.8
          (≤ 2 h left an hour ago ⇒ ≤ 1 h left ⇒ expires before the next snapshot)
      last MEDIUM, no sighting an hour earlier                  → ambiguous      0.5
      last time_left SHORT (< 30 min remaining)                 → likely_expired 0.9
      no later snapshot yet                                     → open

    Cancellation correction — a would-be sale is reclassified as likely_cancelled (0.6) when
      (a) cheaper listings of the same item variant existed on the realm both at its last sighting and in the
          snapshot where it vanished (buyers take the cheapest first; hourly minimum prices), or
      (b) in the snapshot where it vanished, a new listing of the same variant appears at the same price or
          up to 1 % below it (cancel-and-repost or a tiny self-undercut, e.g. by posting bots).
    This makes sales estimates conservative.

    Known bias: a cancelled auction looks like a sale (hence confidence < 1).

    Incremental: each run recomputes every auction seen in the last `lifecycle_window_hours` (default 72 h,
    longer than the 48 h maximum listing duration) and replaces their rows; the earliest sighting is kept from
    the existing row. Snapshots that arrive late (archive pulls) move the window back to 48 h before the oldest
    of them (macros/incremental_windows.sql). Re-running is idempotent.
-#}
{{
    config(
        materialized='incremental',
        unique_key=['connected_realm_id', 'auction_id'],
        incremental_strategy='delete+insert',
        indexes=[
            {'columns': ['connected_realm_id', 'auction_id'], 'unique': True},
            {'columns': ['closed_ts']},
            {'columns': ['last_seen_ts']},
            {'columns': ['loaded_through']},
        ],
    )
}}

{% set window_hours = var('lifecycle_window_hours', 72) %}
{% set window_start = window_start_literal('last_seen_ts', window_hours, lookback_hours=48, snapshot_filter="source_kind = 'realm'") %}

with window_start as (
    -- Late snapshots reopen every auction that may have been listed up to 48 h before them.
    select {{ window_start }} as ts
),

observations as (
    select
        connected_realm_id,
        auction_id,
        snapshot_ts,
        item_id,
        bonus_lists_json,
        pet_species_id,
        pet_quality_id,
        pet_level,
        quantity,
        unit_buyout_gold,
        bid_gold,
        time_left
    from {{ ref('stg_blizzard__realm_auctions') }}
    where snapshot_ts >= {{ window_start }}
),

sightings as (
    -- One row per auction. array_agg(... order by snapshot_ts desc)[1] is the value at the last sighting,
    -- [2] the one at the sighting before it (needed for the MEDIUM rule).
    select
        connected_realm_id,
        auction_id,
        min(snapshot_ts) as first_seen_ts,
        max(snapshot_ts) as last_seen_ts,
        (array_agg(time_left order by snapshot_ts))[1] as first_time_left,
        (array_agg(time_left order by snapshot_ts desc))[1] as last_time_left,
        (array_agg(time_left order by snapshot_ts desc))[2] as prev_time_left,
        (array_agg(snapshot_ts order by snapshot_ts desc))[2] as prev_seen_ts,
        (array_agg(unit_buyout_gold order by snapshot_ts desc))[1] as unit_buyout_gold,
        (array_agg(bid_gold order by snapshot_ts desc))[1] as bid_gold,
        (array_agg(quantity order by snapshot_ts desc))[1] as quantity,
        min(item_id) as item_id,
        min(bonus_lists_json) as bonus_lists_json,
        min(pet_species_id) as pet_species_id,
        min(pet_quality_id) as pet_quality_id,
        max(pet_level) as pet_level
    from observations
    group by connected_realm_id, auction_id
),

{% if is_incremental() %}
merged as (
    -- The earliest sighting (and its time left) may lie before the window: keep it from the existing row.
    select
        s.connected_realm_id,
        s.auction_id,
        least(s.first_seen_ts, e.first_seen_ts) as first_seen_ts,
        s.last_seen_ts,
        case when e.first_seen_ts < s.first_seen_ts then e.first_time_left else s.first_time_left end
            as first_time_left,
        s.last_time_left,
        s.prev_time_left,
        s.prev_seen_ts,
        s.unit_buyout_gold,
        s.bid_gold,
        s.quantity,
        s.item_id,
        s.bonus_lists_json,
        s.pet_species_id,
        s.pet_quality_id,
        s.pet_level
    from sightings s
    left join (select connected_realm_id, auction_id, first_seen_ts, first_time_left from {{ this }}) e
        using (connected_realm_id, auction_id)
),
{% else %}
merged as (
    select
        connected_realm_id, auction_id, first_seen_ts, last_seen_ts, first_time_left, last_time_left,
        prev_time_left, prev_seen_ts, unit_buyout_gold, bid_gold, quantity, item_id, bonus_lists_json, pet_species_id, pet_quality_id, pet_level
    from sightings
),
{% endif %}

keyed as (
    select
        m.*,
        {{ item_variant_key('m.item_id', sorted_bonus_ids('m.bonus_lists_json'), 'm.pet_species_id', 'm.pet_quality_id', 'm.pet_level') }}
            as item_variant_key
    from merged m
),

closed as (
    -- The next snapshot of the realm after the last sighting is when the auction was found missing (closed).
    select
        m.*,
        rs.next_snapshot_ts as closed_ts,
        rs.gap_to_next,
        coalesce(m.last_seen_ts - m.prev_seen_ts <= interval '90 minutes', false) as has_prev_hour,
        first_rs.snapshot_ts is not null as is_left_censored
    from keyed m
    join {{ ref('int_realm_snapshots') }} rs
        on rs.connected_realm_id = m.connected_realm_id and rs.snapshot_ts = m.last_seen_ts
    left join {{ ref('int_realm_snapshots') }} first_rs
        on first_rs.connected_realm_id = m.connected_realm_id
       and first_rs.snapshot_ts = m.first_seen_ts
       and first_rs.is_first_snapshot
),

classified as (
    -- (a) cheaper listings of the same variant both before and after it vanished: a buyer would have taken one
    -- of those first, so this auction was more likely cancelled than bought.
    select
        c.*,
        coalesce(c.unit_buyout_gold > at_last.min_unit_buyout_gold
                 and c.unit_buyout_gold > at_close.min_unit_buyout_gold, false)
            or repost.auction_id is not null as is_probable_cancel
    from closed c
    left join (
        -- (b) reposts: new listings at the same price (or ≤ 1 % below) first seen where another one vanished
        select distinct c2.connected_realm_id, c2.auction_id
        from closed c2
        join keyed n
            on n.connected_realm_id = c2.connected_realm_id
           and n.item_variant_key = c2.item_variant_key
           and n.first_seen_ts = c2.closed_ts
           and n.unit_buyout_gold between c2.unit_buyout_gold * {{ 1 - var('repost_price_tolerance', 0.01) }}
                                       and c2.unit_buyout_gold
           and n.auction_id <> c2.auction_id
    ) repost using (connected_realm_id, auction_id)
    left join {{ ref('int_realm_listings_hourly') }} at_last
        on at_last.connected_realm_id = c.connected_realm_id
       and at_last.item_variant_key = c.item_variant_key
       and at_last.snapshot_hour = date_trunc('hour', c.last_seen_ts)
    left join {{ ref('int_realm_listings_hourly') }} at_close
        on at_close.connected_realm_id = c.connected_realm_id
       and at_close.item_variant_key = c.item_variant_key
       and at_close.snapshot_hour = date_trunc('hour', c.closed_ts)
)

select
    connected_realm_id,
    auction_id,
    item_id,
    item_variant_key,
    {{ sorted_bonus_ids('bonus_lists_json') }} as bonus_ids,
    pet_species_id,
    pet_quality_id,
    pet_level,
    quantity,
    unit_buyout_gold,
    bid_gold,
    first_seen_ts,
    last_seen_ts,
    closed_ts,
    first_time_left,
    last_time_left,
    prev_time_left,
    is_left_censored,
    extract(epoch from last_seen_ts - first_seen_ts) / 3600.0 as observed_hours,
    case
        when closed_ts is null then 'open'
        when gap_to_next > interval '90 minutes' then 'ambiguous'
        when last_time_left in ('LONG', 'VERY_LONG') and is_probable_cancel then 'likely_cancelled'
        when last_time_left in ('LONG', 'VERY_LONG') then 'likely_sold'
        when last_time_left = 'MEDIUM' and has_prev_hour and prev_time_left in ('LONG', 'VERY_LONG')
            and is_probable_cancel then 'likely_cancelled'
        when last_time_left = 'MEDIUM' and has_prev_hour and prev_time_left in ('LONG', 'VERY_LONG') then 'likely_sold'
        when last_time_left = 'MEDIUM' and has_prev_hour and prev_time_left = 'MEDIUM' then 'likely_expired'
        when last_time_left = 'MEDIUM' then 'ambiguous'
        when last_time_left = 'SHORT' then 'likely_expired'
        else 'ambiguous'
    end as outcome,
    case
        when closed_ts is null then null
        when gap_to_next > interval '90 minutes' then 0.3
        when last_time_left in ('LONG', 'VERY_LONG') and is_probable_cancel then 0.6
        when last_time_left in ('LONG', 'VERY_LONG') then 0.8
        when last_time_left = 'MEDIUM' and has_prev_hour and prev_time_left in ('LONG', 'VERY_LONG')
            and is_probable_cancel then 0.6
        when last_time_left = 'MEDIUM' and has_prev_hour and prev_time_left in ('LONG', 'VERY_LONG') then 0.7
        when last_time_left = 'MEDIUM' and has_prev_hour and prev_time_left = 'MEDIUM' then 0.8
        when last_time_left = 'MEDIUM' then 0.5
        when last_time_left = 'SHORT' then 0.9
        else 0.3
    end as outcome_confidence,
    case when closed_ts is not null then extract(epoch from closed_ts - first_seen_ts) / 3600.0 end
        as hours_to_close,
    {{ current_loaded_through() }} as loaded_through
from classified
