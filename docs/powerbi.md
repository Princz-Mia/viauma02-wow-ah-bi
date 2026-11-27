# Power BI report — build guide

Report file: `powerbi/wow-ah-bi.pbix`, plus a Power BI project (`.pbip`) for diffs. Business logic lives in
dbt; Power BI only models, measures and visualizes.

## 1. Before loading: switch off auto-detection

In a new file, **File → Options and settings → Options**:

| Section | Setting | Value |
|---|---|---|
| GLOBAL → Data Load | Time intelligence: *Auto date/time for new files* | off |
| CURRENT FILE → Data Load | Relationships: *Import relationships from data sources on first load* | off |
| CURRENT FILE → Data Load | Relationships: *Autodetect new relationships after data is loaded* | off |
| CURRENT FILE → Data Load | Time intelligence: *Auto date/time* | off |

With these on, Power BI builds a hidden date table for every date column and compares column values across
all tables after the load ("Detecting relationships…"), which can take hours on millions of rows.
The relationships are created by hand in step 4; `dim_date` is the only date table.

If a load hangs on "Detecting relationships…": Close; if Power BI does not respond, end
*Power BI Desktop* in Task Manager and start a new file with the options above.

## 2. Connect

Home → Get data → **PostgreSQL database**

| Field | Value |
|---|---|
| Server | `localhost:5436` |
| Database | `wow_ah_bi` |
| Data connectivity mode | **Import** |
| User / password | `reporter` / value of `REPORTER_PG_PASSWORD` in `.env` (Database tab of the credential dialog) |

Why Import and not DirectQuery: the report views are a few million rows, Import gives fast cross-filtering
and full DAX time intelligence, and the report keeps working in the demo even if the database is down. The
data changes hourly; a manual refresh before use is enough.

## 3. Tables to load (about 5.4 million rows)

Select exactly these; the `rpt_*` views are the report-shaped versions of the large facts (only the needed
columns, integer date keys, only useful rows).

| Table | Rows | Role |
|---|---|---|
| `marts.dim_date` | 457 | date dimension → **Mark as date table** on `calendar_date` |
| `marts.dim_time_of_day` | 24 | hour dimension |
| `marts.dim_realm` | 8 | realm dimension; in Power Query create two more with **Reference**: `Buy Realm`, `Sell Realm` |
| `marts.dim_item` | 31 k | item dimension (SCD2), for commodities |
| `marts.dim_item_variant` | 163 k | variant dimension with the item hierarchy, for realm markets |
| `marts.rpt_listing_daily` | 2.3 M | supply and asking prices per realm × variant × day |
| `marts.rpt_item_daily_sales` | 2.7 M | estimated sales per realm × variant × day |
| `marts.rpt_commodity_daily` | 250 k | commodity market per item × day |
| `marts.fact_token_price` | small | WoW Token price per hour |
| `analytics.fact_gold_value_daily` | 392 | gold → EUR / HUF per day |
| `analytics.rpt_arbitrage` | 65 k | arbitrage, last 14 days, cheapest buy realm per route |
| `analytics.agg_market_timing` | 1.5 k | weekday × hour heatmap |
| `analytics.agg_reset_effect` | 167 | price after the weekly reset |
| `ops.ops_source_coverage_daily`, `ops.pipeline_runs`, `ops.quality_results` | small | data health |

Do **not** load the large facts (`fact_auction_lifecycle`, `fact_listing_daily`, `fact_item_daily_sales`,
`fact_commodity_hourly`, `fact_arbitrage_opportunity`): the `rpt_*` views carry what the report needs.

Power Query: only rename the tables (drop the schema prefix) and check that `item_key` and
`item_variant_key` are Text.

## 4. Relationships (Model view → Manage relationships → New)

All one-to-many, single direction (dimension → fact).

| From (one) | To (many) |
|---|---|
| `dim_date[date_key]` | `date_key` of `rpt_listing_daily`, `rpt_item_daily_sales`, `rpt_commodity_daily`, `rpt_arbitrage`, `fact_token_price`, `fact_gold_value_daily` |
| `dim_time_of_day[hour_key]` | `fact_token_price[hour_key]`, `agg_market_timing[hour_key]` |
| `dim_realm[realm_key]` | `rpt_listing_daily`, `rpt_item_daily_sales` |
| `Buy Realm[realm_key]` | `rpt_arbitrage[buy_realm_key]` |
| `Sell Realm[realm_key]` | `rpt_arbitrage[sell_realm_key]` |
| `dim_item[item_key]` | `rpt_commodity_daily[item_key]` |
| `dim_item_variant[item_variant_key]` | `rpt_listing_daily`, `rpt_item_daily_sales`, `rpt_arbitrage` |

Realm facts are filtered by item through `dim_item_variant` only (it carries the current item's class,
subclass and name); `dim_item` serves the commodity market. Do not relate `dim_item` to the realm facts or
to `dim_item_variant`: that would create ambiguous filter paths.

Hierarchies: `dim_item_variant` **Item hierarchy** = `item_class` → `item_subclass` → `item_name` →
`variant_label`; `dim_item` **Commodity hierarchy** = `item_class` → `item_subclass` → `item_name`.

## 5. Measures (DAX)

Create a table `Measures` (Enter data, one empty column) and paste these.

```DAX
Min Buyout = MIN ( rpt_listing_daily[min_unit_buyout_gold] )

Median Ask Price = MEDIAN ( rpt_listing_daily[median_unit_buyout_gold] )

Active Listings = SUM ( rpt_listing_daily[avg_listings] )

New Listings = SUM ( rpt_listing_daily[new_listings] )

Est. Units Sold = SUM ( rpt_item_daily_sales[est_units_sold] )

Units Expired = SUM ( rpt_item_daily_sales[units_expired] )

Est. Turnover (gold) = SUM ( rpt_item_daily_sales[est_turnover_gold] )

Sell-Through % =
DIVIDE ( [Est. Units Sold], [Est. Units Sold] + [Units Expired] )

Avg Sale Price = DIVIDE ( [Est. Turnover (gold)], [Est. Units Sold] )

Avg Hours to Sell = AVERAGE ( rpt_item_daily_sales[avg_hours_to_sell] )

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

Net Arbitrage Margin = SUM ( rpt_arbitrage[net_margin_gold] )

Net Arbitrage Margin HUF = SUM ( rpt_arbitrage[net_margin_huf] )

Arbitrage Score = MAX ( rpt_arbitrage[score] )

Expected Days to Sell = AVERAGE ( rpt_arbitrage[expected_days_to_sell] )

Opportunities = COUNTROWS ( rpt_arbitrage )

Data Freshness (h) =
DATEDIFF ( MAX ( ops_source_coverage_daily[coverage_date] ), TODAY (), DAY ) * 24

Coverage % =
DIVIDE (
    SUM ( ops_source_coverage_daily[live_hours] ) + SUM ( ops_source_coverage_daily[archive_hours] ),
    SUM ( ops_source_coverage_daily[expected_hours] )
)

Checks Failed = CALCULATE ( COUNTROWS ( quality_results ), quality_results[passed] = FALSE () )

Commodity Median Price = AVERAGE ( rpt_commodity_daily[avg_median_unit_price_gold] )

Commodity Min Price = MIN ( rpt_commodity_daily[min_unit_price_gold] )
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
    MAX ( rpt_arbitrage[net_margin_gold] ) >= [Min Margin Value]
        && MAX ( rpt_arbitrage[liquidity_units_per_day] ) >= [Min Liquidity Value]
        && MAX ( rpt_arbitrage[buy_price_gold] ) <= [Budget Value],
    1, 0
)
```

Use `Opportunity Visible = 1` as a visual-level filter on the arbitrage visuals. `rpt_arbitrage` already
holds one row per variant and sell realm: the cheapest realm to buy from.

## 6. Pages

1. **Market Overview** (KPI dashboard) — cards: Token Price (gold), HUF per 1000 Gold, Est. Turnover
   (gold), Active Listings, Data Freshness (h). Line chart: Est. Turnover (gold) and Turnover 7d MA by
   `calendar_date`; table with DoD % / WoW %. Slicers: `dim_realm[realm_name]`, `dim_date[calendar_date]`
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

## 7. Refresh

Home → Refresh. Before a demo: make sure Docker is running and the last transform run in Dagster succeeded.
