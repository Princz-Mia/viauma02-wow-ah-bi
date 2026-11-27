# Power BI report — build guide

Report file: `powerbi/wow-ah-bi.pbix`, plus a Power BI project (`.pbip`) for diffs. Business logic lives in
dbt; Power BI only models, measures and visualizes.

## 1. Connect

Home → Get data → **PostgreSQL database**

| Field | Value |
|---|---|
| Server | `localhost:5436` |
| Database | `wow_ah_bi` |
| Data connectivity mode | **Import** |
| User / password | `reporter` / value of `REPORTER_PG_PASSWORD` in `.env` (Database tab of the credential dialog) |

Why Import and not DirectQuery: the marts are small after aggregation (a few million rows), Import gives fast
cross-filtering and full DAX time intelligence, and the report keeps working in the demo even if the
database is down. The data changes hourly; a manual refresh before use is enough.

## 2. Tables to load

| Table | Role |
|---|---|
| `marts.dim_date` | date dimension → **Mark as date table** on `calendar_date` |
| `marts.dim_time_of_day` | hour dimension |
| `marts.dim_realm` | realm dimension; load it **three times** in Power Query (Reference): `Realm`, `Buy Realm`, `Sell Realm` |
| `marts.dim_item` | item dimension (SCD2) |
| `marts.dim_item_variant` | variant dimension |
| `marts.dim_event` | events (markers) |
| `marts.fact_listing_daily` | supply and asking prices |
| `marts.fact_item_daily_sales` | estimated sales |
| `marts.fact_commodity_hourly` | commodity market by hour |
| `marts.fact_token_price` | WoW Token price |
| `analytics.fact_gold_value_daily` | gold → EUR / HUF |
| `analytics.fact_arbitrage_opportunity` | arbitrage (filter in Power Query: `as_of_date` ≥ today − 14) |
| `analytics.agg_market_timing` | hour-of-week heatmap |
| `analytics.agg_reset_effect` | price after weekly reset |
| `ops.ops_source_coverage_daily`, `ops.pipeline_runs`, `ops.quality_results` | data health |

Not loaded: `marts.fact_auction_lifecycle` (one row per auction, too large; its results are in
`fact_item_daily_sales`).

Power Query: only rename tables (drop the schema prefix) and set `item_key` / `item_variant_key` to Text.

## 3. Relationships (Model view)

All one-to-many, single direction (dimension → fact).

| From (one) | To (many) |
|---|---|
| `dim_date[date_key]` | `date_key` of every fact and `fact_gold_value_daily` |
| `dim_time_of_day[hour_key]` | `fact_commodity_hourly[hour_key]`, `fact_token_price[hour_key]`, `agg_market_timing[hour_key]` |
| `Realm[realm_key]` | `fact_listing_daily`, `fact_item_daily_sales` |
| `Buy Realm[realm_key]` | `fact_arbitrage_opportunity[buy_realm_key]` |
| `Sell Realm[realm_key]` | `fact_arbitrage_opportunity[sell_realm_key]` |
| `dim_item[item_key]` | `fact_commodity_hourly` |
| `dim_item_variant[item_variant_key]` | `fact_listing_daily`, `fact_item_daily_sales`, `fact_arbitrage_opportunity` |

Realm facts are filtered by item through `dim_item_variant` only (it carries the current item's class,
subclass and name); `dim_item` serves the commodity market. Do not relate `dim_item` to the realm facts or
to `dim_item_variant`: that would create ambiguous filter paths.

Hierarchies: `dim_item_variant` **Item hierarchy** = `item_class` → `item_subclass` → `item_name` →
`variant_label`; `dim_item` **Commodity hierarchy** = `item_class` → `item_subclass` → `item_name`.

## 4. Measures (DAX)

Create a table `Measures` (Enter data, one empty column) and paste these.

```DAX
Min Buyout = MIN ( fact_listing_daily[min_unit_buyout_gold] )

Median Ask Price = MEDIAN ( fact_listing_daily[median_unit_buyout_gold] )

Active Listings = SUM ( fact_listing_daily[avg_listings] )

New Listings = SUM ( fact_listing_daily[new_listings] )

Est. Units Sold = SUM ( fact_item_daily_sales[est_units_sold] )

Units Expired = SUM ( fact_item_daily_sales[units_expired] )

Est. Turnover (gold) = SUM ( fact_item_daily_sales[est_turnover_gold] )

Sell-Through % =
DIVIDE ( [Est. Units Sold], [Est. Units Sold] + [Units Expired] )

Avg Sale Price = DIVIDE ( [Est. Turnover (gold)], [Est. Units Sold] )

Avg Hours to Sell = AVERAGE ( fact_item_daily_sales[avg_hours_to_sell] )

Token Price (gold) = AVERAGE ( fact_token_price[token_price_gold] )

HUF per 1000 Gold = AVERAGE ( fact_gold_value_daily[huf_per_1000_gold] )

EUR per 1000 Gold = AVERAGE ( fact_gold_value_daily[eur_per_1000_gold] )

Turnover HUF =
SUMX (
    VALUES ( dim_date[date_key] ),
    [Est. Turnover (gold)] * CALCULATE ( AVERAGE ( fact_gold_value_daily[huf_per_gold] ) )
)

Turnover 7d MA =
AVERAGEX (
    DATESINPERIOD ( dim_date[calendar_date], MAX ( dim_date[calendar_date] ), -7, DAY ),
    [Est. Turnover (gold)]
)

Turnover DoD % =
VAR prev = CALCULATE ( [Est. Turnover (gold)], DATEADD ( dim_date[calendar_date], -1, DAY ) )
RETURN DIVIDE ( [Est. Turnover (gold)] - prev, prev )

Turnover WoW % =
VAR prev = CALCULATE ( [Est. Turnover (gold)], DATEADD ( dim_date[calendar_date], -7, DAY ) )
RETURN DIVIDE ( [Est. Turnover (gold)] - prev, prev )

Price Index vs 7d =
DIVIDE (
    [Median Ask Price],
    AVERAGEX (
        DATESINPERIOD ( dim_date[calendar_date], MAX ( dim_date[calendar_date] ), -7, DAY ),
        [Median Ask Price]
    )
)

Net Arbitrage Margin = SUM ( fact_arbitrage_opportunity[net_margin_gold] )

Net Arbitrage Margin HUF = SUM ( fact_arbitrage_opportunity[net_margin_huf] )

Arbitrage Score = MAX ( fact_arbitrage_opportunity[score] )

Expected Days to Sell = AVERAGE ( fact_arbitrage_opportunity[expected_days_to_sell] )

Opportunities = COUNTROWS ( fact_arbitrage_opportunity )

Data Freshness (h) =
DATEDIFF ( MAX ( ops_source_coverage_daily[coverage_date] ), TODAY (), DAY ) * 24

Coverage % =
DIVIDE (
    SUM ( ops_source_coverage_daily[live_hours] ) + SUM ( ops_source_coverage_daily[archive_hours] ),
    SUM ( ops_source_coverage_daily[expected_hours] )
)

Checks Failed = CALCULATE ( COUNTROWS ( quality_results ), quality_results[passed] = FALSE () )
```

What-if parameters (Modeling → New parameter → Numeric range):

| Parameter | Range | Default |
|---|---|---|
| `Min Margin` (gold) | 0 – 10,000, step 50 | 100 |
| `Min Liquidity` (units/day) | 0 – 20, step 0.5 | 0.5 |
| `Budget` (gold) | 0 – 1,000,000, step 1,000 | 100,000 |

```DAX
Opportunity Visible =
IF (
    MAX ( fact_arbitrage_opportunity[net_margin_gold] ) >= [Min Margin Value]
        && MAX ( fact_arbitrage_opportunity[liquidity_units_per_day] ) >= [Min Liquidity Value]
        && MAX ( fact_arbitrage_opportunity[buy_price_gold] ) <= [Budget Value],
    1, 0
)
```

Use `Opportunity Visible = 1` as a visual-level filter on the arbitrage visuals, and `is_best_buy_realm = true`
on the ranked table (one row per variant and sell realm: the cheapest realm to buy from).

## 5. Pages

1. **Market Overview** (KPI dashboard) — cards: Token Price (gold), HUF per 1000 Gold, Est. Turnover
   (gold), Active Listings, Data Freshness (h). Line chart: Est. Turnover (gold) and Turnover 7d MA by
   `calendar_date`; table with DoD % / WoW %. Slicers: `Realm[realm_name]`, `dim_date[calendar_date]`
   (between).
2. **Item Explorer** — matrix with the item hierarchy (drill-down class → subclass → item → variant) and
   Est. Units Sold, Sell-Through %, Median Ask Price. Combo chart by date: columns Est. Units Sold, lines
   Min Buyout and Median Ask Price. Clicking an item cross-filters the page. Drill-through page
   **Item Detail** (drill-through field `item_name`): realms side by side (clustered bar of Median Ask
   Price and Sell-Through % by realm), Avg Hours to Sell.
3. **Cross-Realm Arbitrage** — table: variant_label, Buy Realm, Sell Realm, buy_price_gold,
   sell_price_gold, Net Arbitrage Margin, Net Arbitrage Margin HUF, liquidity, Expected Days to Sell,
   Arbitrage Score (conditional formatting: data bars on margin, color scale on score), sorted by score.
   Matrix: rows `Buy Realm[realm_name]`, columns `Sell Realm[realm_name]`, values Opportunities (drill-down
   to items). Slicer `as_of_date` (latest by default), the three what-if sliders, filter
   `passes_filters = true` (toggle via bookmark "All candidates" / "Filtered").
4. **Market Timing** — matrix heatmap from `agg_market_timing`: rows `iso_weekday`, columns `hour_key`
   (label `dim_time_of_day[hour_label]`), values average `relative_price_index` (background color scale:
   green low = buy, red high = sell); second matrix with `avg_units_sold`. Slicer `market`. Line chart from
   `agg_reset_effect`: `relative_price_index` by `hours_since_reset`.
5. **Data Health** — stacked column of live / archive / missing hours by `coverage_date`
   (`ops_source_coverage_daily`), Coverage % card, table of `quality_results` (tool, check, passed) with
   Checks Failed card, table of recent `pipeline_runs`.

Bookmarks: "Filtered" / "All candidates" on the arbitrage page; a "Reset filters" bookmark on each page;
navigation buttons between pages.

## 6. Refresh

Home → Refresh. Before a demo: make sure Docker is running and the last transform run in Dagster succeeded.
