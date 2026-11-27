-- Periodic snapshot: EUR → currency reference rate per calendar day (ECB; non-business days carried forward).
select
    to_char(rate_date, 'YYYYMMDD')::int as date_key,
    rate_date,
    quote_currency as currency_code,
    rate as eur_rate,
    is_carried_forward
from {{ ref('stg_frankfurter__fx_rates') }}
where base_currency = 'EUR'
