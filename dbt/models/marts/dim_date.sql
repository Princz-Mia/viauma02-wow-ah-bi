{#-
    Calendar dimension (one row per day). WoW weeks run reset to reset: EU realms reset on Wednesday 04:00 UTC,
    so at day grain a WoW week starts on Wednesday. Event flags come from the game_events seed.
-#}
with days as (
    select generate_series(date '2025-11-01', date '2027-01-31', interval '1 day')::date as calendar_date
),

events as (
    select
        d.calendar_date,
        string_agg(e.event_name, ', ' order by e.start_date) as event_names,
        bool_or(e.event_type = 'patch') as is_patch_day,
        bool_or(e.event_type = 'holiday') as is_holiday_event
    from days d
    join {{ ref('game_events') }} e on d.calendar_date between e.start_date and e.end_date
    group by d.calendar_date
),

base as (
    select
        calendar_date,
        extract(isodow from calendar_date)::int as iso_weekday,
        -- Step back to the latest Wednesday (ISO day 3) on or before the date.
        calendar_date - ((extract(isodow from calendar_date)::int - {{ var('weekly_reset_dow') }} + 7) % 7)
            as wow_week_start
    from days
)

select
    to_char(b.calendar_date, 'YYYYMMDD')::int as date_key,
    b.calendar_date,
    extract(year from b.calendar_date)::int as year,
    extract(quarter from b.calendar_date)::int as quarter,
    extract(month from b.calendar_date)::int as month,
    to_char(b.calendar_date, 'Mon') as month_name,
    extract(isoyear from b.calendar_date)::int * 100 + extract(week from b.calendar_date)::int as iso_year_week,
    b.iso_weekday,
    to_char(b.calendar_date, 'Dy') as weekday_name,
    b.iso_weekday in (6, 7) as is_weekend,
    b.iso_weekday = {{ var('weekly_reset_dow') }} as is_reset_day,
    b.wow_week_start,
    to_char(b.wow_week_start, 'YYYYMMDD')::int as wow_week_id,
    (b.calendar_date - b.wow_week_start) as days_since_reset,
    coalesce(e.is_patch_day, false) as is_patch_day,
    coalesce(e.is_holiday_event, false) as is_holiday_event,
    e.event_names
from base b
left join events e using (calendar_date)
