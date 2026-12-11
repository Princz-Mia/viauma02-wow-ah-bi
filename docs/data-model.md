# Data model

PostgreSQL database `wow_ah_bi`, one schema per layer. Power BI reads only `marts`, `analytics` and `ops`
(role `reporter`).

| Layer | Schema | Built by | Content |
|---|---|---|---|
| Landing | files `data/landing/` | dlt (filesystem) | Snapshot rows as Parquet, one folder per snapshot hour and source system |
| Raw | `raw` | dlt (postgres) | Typed snapshot rows, day-partitioned; registry `raw.snapshots`; static data; FX |
| Staging | `staging` | dbt views | Renamed, typed, copper → gold, variant key, FX filled for every day, seeds |
| Intermediate | `intermediate` | dbt incremental | Realm snapshot calendar (view), auction lifecycle, hourly listing and commodity statistics |
| Snapshots | `snapshots` | dbt snapshot | SCD Type 2 history of items |
| Marts | `marts` | dbt | Galaxy schema: conformed dimensions and facts |
| Analytics | `analytics` | dbt | Gold value, arbitrage, market timing |
| Ops | `ops` | dbt views, Dagster | Snapshot coverage (live / archive / missing); `pipeline_runs` and `quality_results` written by the `ops/pipeline_health` asset |

Retention: the Blizzard API terms allow keeping raw API data for at most 30 days, so the daily maintenance job
removes landing hours, raw partitions and archive files older than that. Everything derived from them
(intermediate, marts, analytics) is kept.

## Galaxy schema

```mermaid
erDiagram
    dim_date ||--o{ fact_listing_daily : date_key
    dim_date ||--o{ fact_item_daily_sales : date_key
    dim_date ||--o{ fact_commodity_hourly : date_key
    dim_date ||--o{ fact_token_price : date_key
    dim_date ||--o{ fact_fx_rate : date_key
    dim_date ||--o{ fact_gold_value_daily : date_key
    dim_date ||--o{ fact_arbitrage_opportunity : date_key
    dim_date ||--o{ fact_auction_lifecycle : first_seen_date_key
    dim_time_of_day ||--o{ fact_commodity_hourly : hour_key
    dim_time_of_day ||--o{ fact_token_price : hour_key
    dim_realm ||--o{ fact_listing_daily : realm_key
    dim_realm ||--o{ fact_item_daily_sales : realm_key
    dim_realm ||--o{ fact_auction_lifecycle : realm_key
    dim_realm ||--o{ fact_arbitrage_opportunity : "buy_realm_key / sell_realm_key"
    dim_item ||--o{ dim_item_variant : item_key
    dim_item ||--o{ fact_listing_daily : item_key
    dim_item ||--o{ fact_item_daily_sales : item_key
    dim_item ||--o{ fact_commodity_hourly : item_key
    dim_item ||--o{ fact_auction_lifecycle : item_key
    dim_item_variant ||--o{ fact_listing_daily : item_variant_key
    dim_item_variant ||--o{ fact_item_daily_sales : item_variant_key
    dim_item_variant ||--o{ fact_auction_lifecycle : item_variant_key
    dim_item_variant ||--o{ fact_arbitrage_opportunity : item_variant_key
    dim_currency ||--o{ fact_fx_rate : currency_code
```

### Dimensions

| Dimension | Grain / key | Notes |
|---|---|---|
| `dim_date` | day, `date_key` = yyyymmdd | ISO weekday, WoW week (reset to reset, EU Wednesday 04:00 UTC), reset day, patch / holiday flags |
| `dim_time_of_day` | hour (UTC), `hour_key` | CET hour and day part |
| `dim_realm` | connected realm, `realm_key` | member realms, language, population |
| `dim_item` | item version, `item_key` | **SCD Type 2** from `snap_items`; hierarchy item class → subclass → item; first version valid from 1900-01-01; "Unknown item" member |
| `dim_item_variant` | `item_variant_key` | item id + sorted bonus ids, or battle pet species / quality / level band |
| `dim_event` | event | seeded patches and holidays, derived weekly resets |
| `dim_currency` | currency code | EUR, HUF, USD, gold |

### Facts

| Fact | Type | Grain |
|---|---|---|
| `fact_listing_daily` | periodic snapshot | realm × item variant × day |
| `fact_commodity_hourly` | periodic snapshot | commodity item × hour (region) |
| `fact_auction_lifecycle` | **accumulating snapshot** | one realm auction |
| `fact_item_daily_sales` | aggregate (from the lifecycle) | realm × item variant × day of closing |
| `fact_token_price` | periodic snapshot | hour |
| `fact_fx_rate` | periodic snapshot | day × currency |
| `fact_gold_value_daily` | derived | day |
| `fact_arbitrage_opportunity` | derived snapshot | as-of day × item variant × buy realm × sell realm |

### Report views

Power BI loads slim views instead of the large facts: only the columns the report uses and integer keys.

| View | Built on | Rows kept |
|---|---|---|
| `marts.rpt_listing_daily` | `fact_listing_daily` | variants that sold at least once |
| `marts.rpt_item_daily_sales` | `fact_item_daily_sales` | all |
| `marts.rpt_commodity_daily` | `fact_commodity_hourly` | aggregated to item × day |
| `analytics.rpt_arbitrage` | `fact_arbitrage_opportunity` | last 14 days, cheapest buy realm per route, real sale price, ≥ 3 sales in 7 days |

### Analytics aggregates

| Table | Grain | Content |
|---|---|---|
| `agg_market_timing` | market × ISO weekday × hour (UTC) | price index against the item's centred 24-hour mean, sales per hour |
| `agg_reset_effect` | hours since the weekly reset (0–167) | commodity price index against the WoW-week median |

### Ops tables (Data Health page)

| Table | Grain | Written by |
|---|---|---|
| `ops_snapshot_coverage` | hour × source | dbt view: live / archive / missing |
| `ops_source_coverage_daily` | day × source | dbt view: hours per status, coverage % |
| `pipeline_runs` | Dagster run | `ops/pipeline_health` after each transform |
| `quality_results` | asset check (GX check or dbt test) | `ops/pipeline_health`, latest result per check |

## Auction lifecycle inference

The API reports only the current listings. Consecutive snapshots of a connected realm are compared:
an auction is new when first seen, open while it keeps appearing, and closed when the next snapshot of its
realm no longer contains it. The outcome follows from the time left at the last sighting:

| Condition | Outcome | Confidence |
|---|---|---|
| gap to the next snapshot > 90 min | ambiguous | 0.3 |
| LONG or VERY_LONG (≥ 2 h left) | likely_sold | 0.8 |
| MEDIUM, and LONG / VERY_LONG one hour earlier (so ≥ 1 h was left) | likely_sold | 0.7 |
| MEDIUM, and MEDIUM one hour earlier (so ≤ 1 h was left) | likely_expired | 0.8 |
| MEDIUM without a sighting one hour earlier | ambiguous | 0.5 |
| SHORT (< 30 min left) | likely_expired | 0.9 |
| no later snapshot yet | open | – |

**Cancellation correction.** The API cannot tell a sale from a cancellation. A would-be sale becomes
`likely_cancelled` (0.6) when (a) cheaper listings of the same variant existed on the realm both at its last
sighting and when it vanished — buyers take the cheapest first — or (b) a new listing of the same variant
appears at the same price or up to 1 % below it in the snapshot where it vanished (cancel-and-repost or a
tiny self-undercut, e.g. posting bots).
Before the correction, one seller's bot that reposts the same item every few hours looked like 4 sales a day.

**Remaining bias:** cancellations without either signal still count as sales, so estimated sales remain an
upper bound. Auctions already listed in the very first snapshot are flagged `is_left_censored`.

The rules are covered by a dbt unit test (`models/intermediate/_lifecycle_unit_tests.yml`).

## Item variants

The same item id with different bonus ids is a different product (item level, sockets, tertiary stats).
The variant key is md5(item id, sorted bonus ids, pet species, pet quality, pet level band). Player-dependent
modifiers are excluded. In one hour the 8 realms list about 18,000 items as about 80,000 variants;
arbitrage therefore requires a minimum number of observed sales per variant.

## Late data

The archive drop delivers hours that are older than hours already processed from the live API (the laptop
was off). Every incremental model stores `loaded_through`, the newest raw load it has processed, and each run
also recomputes everything that arrived in later loads, however old its snapshot time
(`macros/incremental_windows.sql`). Re-running any model is idempotent.

## Units and conventions

- Prices in gold (1 gold = 10,000 copper). Timestamps in UTC; `snapshot_ts` is the snapshot's Last-Modified.
- Realm listings have quantity 1, so their percentiles equal quantity-weighted ones; commodity percentiles
  are quantity-weighted.
