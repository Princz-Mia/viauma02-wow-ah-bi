# Demo script (10–15 minutes)

## Before the demo (day before)

1. `docker compose ps` — all services up; Dagster UI http://localhost:3001 shows recent green runs.
2. Pull the newest archive days: `uv run python scripts/pull_archive.py`; wait until the sensor has landed them.
3. Export a fallback copy: `.\scripts\export-demo-db.ps1` (restore with `.\scripts\demo-reset.ps1`).
4. Refresh Power BI; refresh the numbers in `docs/findings.md` with `sql/findings.sql`.
5. Open in tabs: Dagster asset graph, Dagster Runs, dbt docs (`cd dbt; uv run dbt docs generate; uv run dbt docs
   serve --port 8081`), Power BI.

## 1. Architecture (1 min)

Sources → dlt → Parquet landing → PostgreSQL raw → dbt (staging → intermediate → marts / analytics) →
Power BI, with Dagster orchestrating and Great Expectations + dbt tests guarding each layer.
Eight sources: Blizzard realm auctions, commodities, WoW Token, static game data; Frankfurter FX; seeds for
events and the token's shop price; the archive drop of an earlier collection.

## 2. Dagster (2 min)

- **Asset graph**: landing → raw → staging → intermediate → marts → analytics → ops.
- **Partitions**: `landing/archive_snapshots` shows ~470 hourly partitions since 2026-11-07.
- **Automation**: live schedule (:35 / :55), archive drop sensor (24-hour runs), hourly transform, daily FX and
  retention, stuck-run sensor (frees the queue after a sleep). Materialize the current hour of `live_ingest` live.
- *(optional)* The data lake without the warehouse: `uv run python scripts/explore_landing.py item 222853`
  (DuckDB on the landing Parquet: one item's asking prices on all eight realms).

## 3. Data quality (3 min)

1. `uv run python scripts/demo_corrupted_batch.py inject --hour 2026-11-26T19` — plants a truncated snapshot
   with duplicated auction ids.
2. Dagster → job `archive_ingest` → partition `2026-11-26-19:00` → Materialize.
3. Show: check **gx_landing_quality failed** (metadata: row_count_ratio and compound-unique expectations),
   **raw_snapshots did not run**; the marts are unchanged.
4. `uv run python scripts/demo_corrupted_batch.py cleanup`, materialize the partition again → green.
5. dbt docs: lineage of `fact_item_daily_sales`, the lifecycle unit test, the test list;
   `ops/mart_quality` check (GX check #2) in Dagster.

## 4. Power BI (5 min)

Market Overview → Item Explorer (drill down class → subclass → item → variant, cross-filter) →
Cross-Realm Arbitrage (what-if sliders, buy × sell matrix) → Market Timing (heatmap, reset curve) →
Data Health (coverage, checks, runs).

## 5. Conclusions (2 min)

From `docs/findings.md`: most listings expire and bots fake sales (correction matters); the market size
per realm; 1,000 gold ≈ 15.6 HUF; buy late evening / sell midday, sell right after the weekly reset;
the best arbitrage routes and their caveat.
