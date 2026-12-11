{#-
    Real-money value of gold per day (Q4): the WoW Token costs a fixed amount of euros in the shop (seed S7) and
    sells for a market price in gold (S3), so gold per euro = token gold price / token euro price. Combined with
    ECB rates (S5) this gives EUR, HUF and USD per 1,000 gold.

    Token prices exist only for hours the live collector ran; days without one use the nearest observed day
    (flagged `is_token_price_estimated`).
-#}
with days as (
    select calendar_date, date_key from {{ ref('dim_date') }}
    where calendar_date between (select min(rate_date) from {{ ref('fact_fx_rate') }}) and current_date
),

token_daily as (
    select (price_hour at time zone 'UTC')::date as price_date, avg(token_price_gold) as token_price_gold
    from {{ ref('fact_token_price') }}
    group by 1
),

token_filled as (
    select
        d.calendar_date,
        d.date_key,
        coalesce(t.token_price_gold, nearest.token_price_gold) as token_price_gold,
        t.token_price_gold is null as is_token_price_estimated
    from days d
    left join token_daily t on t.price_date = d.calendar_date
    left join lateral (
        select token_price_gold from token_daily
        order by abs(price_date - d.calendar_date), price_date desc
        limit 1
    ) nearest on true
),

retail as (
    select price as token_price_eur, valid_from, valid_to
    from {{ ref('token_retail_price') }}
    where region = 'eu' and currency = 'EUR'
),

fx as (
    select
        rate_date,
        max(eur_rate) filter (where currency_code = 'HUF') as eur_huf,
        max(eur_rate) filter (where currency_code = 'USD') as eur_usd
    from {{ ref('fact_fx_rate') }}
    group by 1
)

select
    t.date_key,
    t.calendar_date,
    t.token_price_gold,
    r.token_price_eur,
    -- e.g. 479,200 gold for a 20 EUR token: 23,960 gold per EUR, 0.042 EUR (≈ 15.4 HUF) per 1,000 gold
    t.token_price_gold / r.token_price_eur as gold_per_eur,
    1000 * r.token_price_eur / t.token_price_gold as eur_per_1000_gold,
    1000 * r.token_price_eur / t.token_price_gold * fx.eur_huf as huf_per_1000_gold,
    1000 * r.token_price_eur / t.token_price_gold * fx.eur_usd as usd_per_1000_gold,
    r.token_price_eur * fx.eur_huf / t.token_price_gold as huf_per_gold,
    fx.eur_huf,
    fx.eur_usd,
    t.is_token_price_estimated
from token_filled t
join retail r on t.calendar_date between r.valid_from and r.valid_to
left join fx on fx.rate_date = t.calendar_date
where t.token_price_gold is not null
