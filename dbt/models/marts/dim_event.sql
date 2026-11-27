-- Game events: seeded patches and holidays, plus every EU weekly reset (Wednesday 04:00 UTC) in the calendar.
select
    event_id as event_key,
    event_name,
    event_type,
    start_date,
    end_date,
    source
from {{ ref('game_events') }}

union all

select
    'reset_' || to_char(calendar_date, 'YYYYMMDD') as event_key,
    'Weekly reset' as event_name,
    'reset' as event_type,
    calendar_date as start_date,
    calendar_date as end_date,
    'derived: Wednesday {{ var("weekly_reset_hour_utc") }}:00 UTC' as source
from {{ ref('dim_date') }}
where is_reset_day
