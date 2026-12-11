# Runbook

All commands run from the repository root in PowerShell.

## One-time setup

1. Install Docker Desktop (with "Start Docker Desktop when you sign in"), uv and Power BI Desktop.
2. Copy `.env.example` to `.env` and fill in the Blizzard API client, the PostgreSQL passwords and, for the
   archive drop, the SSH host and key of the external collector.
3. Create the Python environment and start the stack:

```powershell
uv sync
```

```powershell
docker compose up -d --build
```

The first start creates the databases, roles and layer schemas (`sql/init/`). The raw tables are created by
the loader on its first run (`sql/raw/`).

| Service | Address |
|---|---|
| Dagster UI | http://localhost:3001 |
| PostgreSQL | `localhost:5436`, database `wow_ah_bi` (roles `loader`, `transformer`, `reporter`) |

## What runs automatically

| Trigger | Job | What it does |
|---|---|---|
| Schedule `live_hourly_schedule`, :35 and :55 every hour | `live_ingest` | Fetches the current realm auctions, commodities and WoW Token price (conditional requests), lands them as Parquet, runs GX check #1, loads raw |
| Sensor `archive_drop_sensor`, every 5 min | `archive_ingest` | Finds hours in `data/archive_drop` that are not landed yet and processes them in 24-hour runs |
| Schedule `fx_ingest_schedule`, daily 17:00 UTC | `fx_ingest` | Loads ECB EUR→HUF/USD rates (Frankfurter) |
| Schedule, hourly at :05 | `static_ingest` | Realms, item classes and up to 6,000 new or stale items |
| Schedule, hourly at :15 | `transform` | `dbt build` (seeds, item snapshot, models, tests), GX check #2 on the marts, pipeline health → `ops` |
| Schedule, daily 03:30 UTC | `maintenance` | Drops raw partitions, landing hours and archive files older than 30 days; VACUUM / ANALYZE |
| Sensor `stuck_run_sensor`, every 10 min | – | Marks runs failed that have logged nothing for 60 minutes (their worker died in a sleep or restart), so queued runs can start |

Live and archive runs never overlap (tag `wow/writes`); live runs have priority in the queue.
The laptop does not have to stay on: when it is off, the archive drop fills the gap on the next pull.

## Pull new archive days

```powershell
uv run python scripts/pull_archive.py
```

Read-only on the remote host. It pulls from the newest local day (again, as it may have been partial) up to
today, verifies every file against the collector's SHA-256 registry and moves them into `data/archive_drop`.
The sensor picks them up within five minutes. `--since YYYY-MM-DD` pulls from an earlier day.

## Is it working?

```powershell
docker compose ps
```

```powershell
uv run python scripts/dagster_runs.py
```

Snapshots per source and system in raw:

```powershell
docker compose exec postgres psql -U postgres -d wow_ah_bi -c "SELECT source_system, count(*), min(snapshot_ts), max(snapshot_ts) FROM raw.snapshots GROUP BY 1"
```

## Ad-hoc questions on the landing zone

DuckDB reads the landing Parquet files directly, without the warehouse (results as Polars data frames):

```powershell
uv run python scripts/explore_landing.py coverage --days 3
```

```powershell
uv run python scripts/explore_landing.py item 222853
```

```powershell
uv run python scripts/explore_landing.py sql "select source_system, count(*) from snapshots group by 1"
```

## Re-process an hour

Landing and raw are idempotent. In the Dagster UI, select the asset and the partition (or range) and
materialize it again; raw skips snapshots that are already loaded. Past hours are never fetched from the API
(it only serves the current state): `landing/live_snapshots` refuses partitions older than one hour.

## Code changes

Code is bind-mounted into the containers. After a change:

```powershell
docker compose restart dagster-code
```

Restart only when no run is in progress (check the Runs page): runs execute inside `dagster-code`, and an
interrupted run stays in `STARTED` and blocks the queue of its group. `stuck_run_sensor` marks such a run
failed after 60 minutes without events; to free the queue sooner, terminate it in the UI ("Mark as canceled").
Then materialize its partitions again (the hourly transform catches up by itself). Dependency changes need
`docker compose up -d --build`.

## Rebuild the transformations from scratch

Incremental models recompute their recent window and any late-arriving hours on every run. A full rebuild
(about 25 minutes for three weeks of history) is needed only after a change to a model's logic:

```powershell
cd dbt; uv run dbt build --full-refresh; cd ..
```

## Demo safety net

```powershell
.\scripts\export-demo-db.ps1
```

saves the reporting schemas to `data\exports`; `.\scripts\demo-reset.ps1` restores the newest export.

## Tests

```powershell
uv run pytest
```

```powershell
cd dbt; uv run dbt test; cd ..
```

dbt tests include a unit test of the auction lifecycle rules (`test_type:unit`). `uv run pytest` also runs
the end-to-end integration test (archive files → landing → raw → `dbt build`) in a throwaway database
`wow_ah_bi_it`; it is skipped when PostgreSQL is not running (`-m "not integration"` skips it explicitly).

## Accept a real change in row counts

GX check #1 rejects a snapshot whose row count is below 20 % or above three times the source's recent median.
When a market really changes that much (on 9 December 2026 Tarren Mill lost 83 % of its listings at the weekly
maintenance), inspect the failed run's `failed_hours` metadata, then launch the same partition range of
`archive_ingest` again with the run tag `wow/row_count_baseline` = `batch` (Launchpad → Edit tags). The batch is
then compared with its own median; every other expectation still applies, and the check metadata records the
override.

## Data-quality demo

```powershell
uv run python scripts/demo_corrupted_batch.py inject --hour 2026-11-26T19
```

then materialize partition `2026-11-26-19:00` of job `archive_ingest`: GX check #1 fails and raw is not
touched. `uv run python scripts/demo_corrupted_batch.py cleanup` and materialize the partition again.

## Findings

`sql/findings.sql` recomputes the headline numbers in `docs/findings.md`.
