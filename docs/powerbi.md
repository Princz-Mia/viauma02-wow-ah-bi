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
The relationships are created by hand in step 4; `marts dim_date` is the only date table.

Also switch off **CURRENT FILE → Data Load → Parallel loading of tables** (*Enable parallel loading of
tables*). With parallel loading the PostgreSQL connector opens several connections at once and the refresh
fails with an authentication (SCRAM) error, followed by "Load was cancelled by an error in loading a previous
table" on the other tables.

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
| `marts dim_date` | 457 | date dimension → **Mark as date table** on `calendar_date` |
| `marts dim_time_of_day` | 24 | hour dimension |
| `marts dim_realm` | 8 | realm dimension; in Power Query right-click it → **Reference**, twice, and rename the copies `Buy Realm` and `Sell Realm` |
| `marts dim_item` | 31 k | item dimension (SCD2), for commodities |
| `marts dim_item_variant` | 163 k | variant dimension with the item hierarchy, for realm markets |
| `marts rpt_listing_daily` | 2.3 M | supply and asking prices per realm × variant × day |
| `marts rpt_item_daily_sales` | 2.7 M | estimated sales per realm × variant × day |
| `marts rpt_commodity_daily` | 250 k | commodity market per item × day |
| `marts fact_token_price` | small | WoW Token price per hour |
| `analytics fact_gold_value_daily` | 392 | gold → EUR / HUF per day |
| `analytics rpt_arbitrage` | 65 k | arbitrage, last 14 days, cheapest buy realm per route |
| `analytics agg_market_timing` | 1.5 k | weekday × hour heatmap |
| `analytics agg_reset_effect` | 167 | price after the weekly reset |
| `ops ops_source_coverage_daily`, `ops pipeline_runs`, `ops quality_results` | small | data health |

Do **not** load the large facts (`fact_auction_lifecycle`, `fact_listing_daily`, `fact_item_daily_sales`,
`fact_commodity_hourly`, `fact_arbitrage_opportunity`): the `rpt_*` views carry what the report needs.

Keep the table names Power BI gives them (`schema table`, e.g. `marts dim_date`); the relationships and DAX
below use exactly these names. In DAX a name with a space is written in apostrophes:
`'marts dim_date'[calendar_date]`. In Power Query only check that `item_key` and `item_variant_key` are Text.

## 4. Relationships (Model view → Manage relationships → New)

All one-to-many, single direction (dimension → fact).

| From (one) | To (many) |
|---|---|
| `'marts dim_date'[date_key]` | `date_key` of `marts rpt_listing_daily`, `marts rpt_item_daily_sales`, `marts rpt_commodity_daily`, `analytics rpt_arbitrage`, `marts fact_token_price`, `analytics fact_gold_value_daily` |
| `'marts dim_time_of_day'[hour_key]` | `'marts fact_token_price'[hour_key]`, `'analytics agg_market_timing'[hour_key]` |
| `'marts dim_realm'[realm_key]` | `marts rpt_listing_daily`, `marts rpt_item_daily_sales` |
| `'Buy Realm'[realm_key]` | `'analytics rpt_arbitrage'[buy_realm_key]` |
| `'Sell Realm'[realm_key]` | `'analytics rpt_arbitrage'[sell_realm_key]` |
| `'marts dim_item'[item_key]` | `'marts rpt_commodity_daily'[item_key]` |
| `'marts dim_item_variant'[item_variant_key]` | `marts rpt_listing_daily`, `marts rpt_item_daily_sales`, `analytics rpt_arbitrage` |

Realm facts are filtered by item through `marts dim_item_variant` only (it carries the current item's class,
subclass and name); `marts dim_item` serves the commodity market. Do not relate `marts dim_item` to the realm facts or
to `marts dim_item_variant`: that would create ambiguous filter paths.

Hierarchies (right-click `item_class` → Create hierarchy, then add the levels): `marts dim_item_variant`
`item_class Hierarchy` = `item_class` → `item_subclass` → `item_name` → `variant_label`; `marts dim_item`
`item_class Hierarchy` = `item_class` → `item_subclass` → `item_name`.

Calculated column for the heatmap rows (select `analytics agg_market_timing` → New column); the number prefix
keeps the weekdays in order:

```DAX
Weekday = SWITCH ( [iso_weekday], 1, "1 Hétfő", 2, "2 Kedd", 3, "3 Szerda", 4, "4 Csütörtök", 5, "5 Péntek", 6, "6 Szombat", 7, "7 Vasárnap" )
```

## 5. Measures (DAX)

Create a table `_Measures` (Home → Enter data, name it `_Measures` — `Measures` itself is a reserved name —, Load). Then select it, click
**New measure**, clear the formula bar (**Ctrl+A**) and paste one measure at a time — the whole line including
its name, e.g. `Min Buyout = MIN ( … )`. Once the table holds a measure, delete its empty column.

```DAX
Min Buyout = MIN ( 'marts rpt_listing_daily'[min_unit_buyout_gold] )

Median Ask Price = MEDIAN ( 'marts rpt_listing_daily'[median_unit_buyout_gold] )

Active Listings = SUM ( 'marts rpt_listing_daily'[avg_listings] )

New Listings = SUM ( 'marts rpt_listing_daily'[new_listings] )

Est. Units Sold = SUM ( 'marts rpt_item_daily_sales'[est_units_sold] )

Units Expired = SUM ( 'marts rpt_item_daily_sales'[units_expired] )

Est. Turnover (gold) = SUM ( 'marts rpt_item_daily_sales'[est_turnover_gold] )

Sell-Through % =
DIVIDE ( [Est. Units Sold], [Est. Units Sold] + [Units Expired] )

Avg Sale Price = DIVIDE ( [Est. Turnover (gold)], [Est. Units Sold] )

Avg Hours to Sell = AVERAGE ( 'marts rpt_item_daily_sales'[avg_hours_to_sell] )

Token Price (gold) = AVERAGE ( 'marts fact_token_price'[token_price_gold] )

HUF per 1000 Gold = AVERAGE ( 'analytics fact_gold_value_daily'[huf_per_1000_gold] )

EUR per 1000 Gold = AVERAGE ( 'analytics fact_gold_value_daily'[eur_per_1000_gold] )

Turnover HUF =
SUMX (
    VALUES ( 'marts dim_date'[date_key] ),
    [Est. Turnover (gold)] * CALCULATE ( AVERAGE ( 'analytics fact_gold_value_daily'[huf_per_gold] ) )
)

Turnover 7d MA =
IF (
    NOT ISBLANK ( [Est. Turnover (gold)] ),  -- no average past the last day with data
    AVERAGEX (
        DATESINPERIOD ( 'marts dim_date'[calendar_date], MAX ( 'marts dim_date'[calendar_date] ), -7, DAY ),
        [Est. Turnover (gold)]
    )
)

Active Listings (avg/day) =
AVERAGEX (
    VALUES ( 'marts dim_date'[date_key] ),
    CALCULATE ( SUM ( 'marts rpt_listing_daily'[avg_listings] ) )
)

Turnover DoD % =
-- blank when the previous day lies outside the selected dates (e.g. the partial first collection day)
VAR currentDate = MAX ( 'marts dim_date'[calendar_date] )
VAR firstSelected = CALCULATE ( MIN ( 'marts dim_date'[calendar_date] ), ALLSELECTED ( 'marts dim_date' ) )
VAR prev = CALCULATE ( [Est. Turnover (gold)], DATEADD ( 'marts dim_date'[calendar_date], -1, DAY ) )
RETURN
    IF ( currentDate - 1 >= firstSelected, DIVIDE ( [Est. Turnover (gold)] - prev, prev ) )

Turnover WoW % =
VAR currentDate = MAX ( 'marts dim_date'[calendar_date] )
VAR firstSelected = CALCULATE ( MIN ( 'marts dim_date'[calendar_date] ), ALLSELECTED ( 'marts dim_date' ) )
VAR prev = CALCULATE ( [Est. Turnover (gold)], DATEADD ( 'marts dim_date'[calendar_date], -7, DAY ) )
RETURN
    IF ( currentDate - 7 >= firstSelected, DIVIDE ( [Est. Turnover (gold)] - prev, prev ) )

Price Index vs 7d =
DIVIDE (
    [Median Ask Price],
    AVERAGEX (
        DATESINPERIOD ( 'marts dim_date'[calendar_date], MAX ( 'marts dim_date'[calendar_date] ), -7, DAY ),
        [Median Ask Price]
    )
)

Net Arbitrage Margin = SUM ( 'analytics rpt_arbitrage'[net_margin_gold] )

Net Arbitrage Margin HUF = SUM ( 'analytics rpt_arbitrage'[net_margin_huf] )

Arbitrage Score = MAX ( 'analytics rpt_arbitrage'[score] )

Expected Days to Sell = AVERAGE ( 'analytics rpt_arbitrage'[expected_days_to_sell] )

Opportunities = COUNTROWS ( 'analytics rpt_arbitrage' )

Data Freshness (h) =
DATEDIFF ( MAX ( 'ops ops_source_coverage_daily'[coverage_date] ), TODAY (), DAY ) * 24

Coverage % =
DIVIDE (
    SUM ( 'ops ops_source_coverage_daily'[live_hours] ) + SUM ( 'ops ops_source_coverage_daily'[archive_hours] ),
    SUM ( 'ops ops_source_coverage_daily'[expected_hours] )
)

Checks Failed =
COALESCE ( CALCULATE ( COUNTROWS ( 'ops quality_results' ), 'ops quality_results'[passed] = FALSE () ), 0 )

Check Status Color =  -- background of the passed column: Conditional formatting → Field value
IF ( SELECTEDVALUE ( 'ops quality_results'[passed] ), "#C8E6C9", "#FFCDD2" )

Commodity Median Price = AVERAGE ( 'marts rpt_commodity_daily'[avg_median_unit_price_gold] )

Commodity Min Price = MIN ( 'marts rpt_commodity_daily'[min_unit_price_gold] )
```

What-if parameters (Modeling → New parameter → Numeric range), then replace each parameter table's formula
with a short list of round values and show it as a **Dropdown** slicer with **Single select** (the *Single value*
slider style rendered without a visible value):

```DAX
Min Margin = GENERATESERIES ( 0, 5000, 250 )

Min Liquidity = GENERATESERIES ( 0, 5, 0.5 )

Budget =
SELECTCOLUMNS (
    { 10000, 50000, 100000, 250000, 500000, 1000000, 5000000 },
    "Budget", [Value]
)

Min Margin Value = SELECTEDVALUE ( 'Min Margin'[Min Margin], 100 )

Min Liquidity Value = SELECTEDVALUE ( 'Min Liquidity'[Min Liquidity], 0.5 )

Budget Value = SELECTEDVALUE ( 'Budget'[Budget], 100000 )
```

Check that the `Min Liquidity` column and the `Min Liquidity Value` measure are *Decimal number* (Column tools /
Measure tools); if they come out as text, every comparison in `Opportunity Visible` fails and the table is empty.

```DAX
Opportunity Visible =
IF (
    MAX ( 'analytics rpt_arbitrage'[net_margin_gold] ) >= [Min Margin Value]
        && MAX ( 'analytics rpt_arbitrage'[liquidity_units_per_day] ) >= [Min Liquidity Value]
        && MAX ( 'analytics rpt_arbitrage'[buy_price_gold] ) <= [Budget Value],
    1, 0
)
```

```DAX
Visible Opportunities =
COUNTROWS (
    FILTER (
        'analytics rpt_arbitrage',
        'analytics rpt_arbitrage'[net_margin_gold] >= [Min Margin Value]
            && 'analytics rpt_arbitrage'[liquidity_units_per_day] >= [Min Liquidity Value]
            && 'analytics rpt_arbitrage'[buy_price_gold] <= [Budget Value]
    )
)
```

Use `Opportunity Visible = 1` as a visual-level filter on the ranked **table** (one row per route), and
`Visible Opportunities` as the value of the buy × sell **matrix** (a cell aggregates many routes, so a row filter
would hide whole realms). `analytics rpt_arbitrage` already
holds one row per variant and sell realm: the cheapest realm to buy from.

## 6. Pages

Six pages; titles and text boxes are in Hungarian, field names stay as in the model.

1. **Market Overview** (KPI dashboard) — cards: Token Price (gold), HUF per 1000 Gold, Est. Turnover
   (gold), Active Listings, Data Freshness (h). Line chart: Est. Turnover (gold) and Turnover 7d MA by
   `calendar_date`; table with Est. Turnover (gold), Turnover DoD % and Turnover WoW % by day (totals off).
   Slicers: `'marts dim_realm'[realm_name]` (dropdown), `'marts dim_date'[calendar_date]` (between; from the
   first full day, 2026-11-08, to yesterday — the first and the current day are partial).
2. **Item Explorer** — matrix with the item hierarchy of `marts dim_item_variant` (drill-down class → subclass →
   item → variant) and Est. Units Sold, Sell-Through %, Median Ask Price, Est. Turnover (gold). Combo chart by
   date: columns Est. Units Sold, lines Min Buyout and Median Ask Price. Clicking a row cross-filters the chart.
   Slicers: realm, date range. Right-click an item → Drill through → **Item Detail**.
3. **Item Detail** (drill-through page, field `'marts dim_item_variant'[item_name]`) — cards Est. Units Sold,
   Sell-Through %, Avg Hours to Sell; clustered bars of Median Ask Price and Sell-Through % by realm (the realms
   side by side); realm and date slicers; back button (top left).
4. **Cross-Realm Arbitrage** — ranked table: variant_label, `'Buy Realm'[realm_name]`, `'Sell Realm'[realm_name]`,
   buy_price_gold, sell_price_gold, Net Arbitrage Margin, Net Arbitrage Margin HUF, liquidity_units_per_day,
   Expected Days to Sell, Arbitrage Score (data bars on the margin, color scale on the score), sorted by
   Arbitrage Score; visual filter `Opportunity Visible = 1`. Matrix: rows `'Buy Realm'[realm_name]`, columns
   `'Sell Realm'[realm_name]`, value Visible Opportunities, with a drill-down level `variant_label` on the rows.
   Slicers: `as_of_date` (single day, the latest), the three what-if dropdowns (Min Margin, Min Liquidity,
   Budget).
   Two bookmarks switch between two copies of the ranked table (Selection pane: one visible at a time):
   **Javasolt lehetőségek** shows the copy with the extra filter `passes_filters = true` (the default
   thresholds of the model), **Minden jelölt** the copy without it. A bookmark navigator shows them as buttons
   (Ctrl+click in Desktop, plain click in the published report). Leave the three what-if slicers without
   visual filters, otherwise their values disappear.
5. **Market Timing** — matrix heatmap from `analytics agg_market_timing`: rows `Weekday`, columns
   `'marts dim_time_of_day'[hour_label]` (CET), values average `relative_price_index` (background color scale:
   green low = buy, red high = sell); second matrix with average `avg_units_sold`. Slicer `market` (single
   select; Commodities (EU) or a realm). Line chart from `analytics agg_reset_effect`: `relative_price_index` by
   `hours_since_reset` (the week after the Wednesday 05:00 CET reset).
6. **Data Health** — stacked column of live / archive / missing hours by `coverage_date`
   (`ops ops_source_coverage_daily`), Coverage %, Data Freshness (h) and Checks Failed cards, table of
   `ops quality_results` (tool, asset, check, passed with Check Status Color as background, evaluated_at), table
   of recent `ops pipeline_runs` (job, status, start, duration).

Patch days: no patch was released during the collection period (the last one, 12.1.5, was on 2026-10-14), so the
report shows the weekly reset effect only; `marts dim_date` already carries `is_patch_day` and `event_names`
for later periods.

## 7. Refresh

Home → Refresh. Before a demo: make sure Docker is running and the last transform run in Dagster succeeded.
If the refresh fails, scroll the Refresh dialog to the first table with a real error message; the
"Load was cancelled by an error in loading a previous table" lines only follow from it. The usual causes:
parallel loading switched on (see step 1), or a transform run is just replacing a table (wait for it, then
refresh again).

Saving: work in the Power BI project (`wow-ah-bi.pbip`); for submission use File → Save as → `wow-ah-bi.pbix`.
