-- Periodic snapshot: WoW Token price (EU) per hour, the last update observed in that hour.
select distinct on (price_hour)
    price_hour,
    {{ date_key('price_hour') }} as date_key,
    extract(hour from price_hour at time zone 'UTC')::int as hour_key,
    token_price_gold,
    price_updated_ts
from {{ ref('stg_blizzard__token_price') }}
order by price_hour, price_updated_ts desc
