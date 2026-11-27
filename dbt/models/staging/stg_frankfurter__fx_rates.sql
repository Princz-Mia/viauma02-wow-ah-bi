-- ECB reference rates (EUR base) for every calendar day: weekends and holidays carry the last published rate.
with published as (
    select rate_date::date as rate_date, base_currency, quote_currency, rate::numeric as rate
    from {{ source('raw', 'fx_rates') }}
),

days as (
    select generate_series(min(rate_date), current_date, interval '1 day')::date as rate_date
    from published
),

currencies as (
    select distinct base_currency, quote_currency from published
)

select
    d.rate_date,
    c.base_currency,
    c.quote_currency,
    p.rate,
    p.rate_date as published_date,
    p.rate_date <> d.rate_date as is_carried_forward
from days d
cross join currencies c
cross join lateral (
    select rate, rate_date
    from published p
    where p.base_currency = c.base_currency
      and p.quote_currency = c.quote_currency
      and p.rate_date <= d.rate_date
    order by p.rate_date desc
    limit 1
) p
