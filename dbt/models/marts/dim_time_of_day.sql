{#-
    Hour of day (UTC). Day parts follow the players' local time: EU realms are on CET (UTC+1) in the collected
    period (November–December, no daylight saving time).
-#}
with hours as (
    select generate_series(0, 23) as hour_utc
)

select
    hour_utc as hour_key,
    hour_utc,
    (hour_utc + 1) % 24 as hour_cet,
    case
        when (hour_utc + 1) % 24 between 0 and 5 then 'Night'
        when (hour_utc + 1) % 24 between 6 and 11 then 'Morning'
        when (hour_utc + 1) % 24 between 12 and 17 then 'Afternoon'
        when (hour_utc + 1) % 24 between 18 and 22 then 'Prime time'
        else 'Late evening'
    end as day_part,
    lpad(((hour_utc + 1) % 24)::text, 2, '0') || ':00 CET' as hour_label
from hours
