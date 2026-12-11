# viauma02-wow-ah-bi

Business intelligence system for the World of Warcraft Auction House (EU): cross-realm arbitrage,
estimated sales and sell-through, market timing and the real-money value of gold.

Built from standard BI tools: **dlt** (ingestion) → **Parquet** landing zone → **PostgreSQL** (raw →
staging → intermediate → marts) with **dbt**, data quality with **Great Expectations** and dbt tests,
orchestration with **Dagster**, reports in **Power BI**.

## Data sources

| Id | Source | Refresh |
|---|---|---|
| S1 | Blizzard API: connected-realm auctions (8 EU connected realms) | hourly |
| S2 | Blizzard API: region-wide commodity auctions | hourly |
| S3 | Blizzard API: WoW Token price | hourly |
| S4 | Blizzard API: realms, items, item classes (static) | daily / new items |
| S5 | Frankfurter: ECB EUR→HUF/USD reference rates | daily |
| S6–S7 | Seeds: game events, WoW Token shop price | manual |
| S8 | Archive drop: raw API responses from the author's earlier collection (since 2026-11-07) | on pull |

## Layout

| Path | Content |
|---|---|
| `ingestion/` | dlt sources: Blizzard client, snapshot parser, archive drop, landing and raw loaders, FX |
| `orchestration/` | Dagster assets, partitions, jobs, schedules, sensors |
| `quality/` | Great Expectations suites |
| `sql/` | database init (roles, schemas) and raw tables |
| `config/` | realm list |
| `scripts/` | archive pull, run overview, DuckDB ad-hoc queries on the landing zone, demo helpers |
| `dbt/` | dbt project: staging → intermediate → marts / analytics / ops, item snapshot (SCD2), seeds, tests |
| `powerbi/` | Power BI report (`.pbix`) and Power BI project (`.pbip`) |
| `tests/` | pytest unit tests with trimmed real snapshots, end-to-end integration test |
| `docs/` | runbook, data model, Power BI guide, demo script, findings |

## Quick start

See [docs/runbook.md](docs/runbook.md).
