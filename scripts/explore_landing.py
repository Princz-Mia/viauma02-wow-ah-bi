"""Ad-hoc analysis of the landing zone with DuckDB, straight on the Parquet files (no warehouse needed).

    uv run python scripts/explore_landing.py coverage [--days 3]
    uv run python scripts/explore_landing.py item 222853 [--hour 2026-11-27T18]
    uv run python scripts/explore_landing.py sql "select count(*) from realm_auctions"

Each landing table is exposed as a DuckDB view over data/landing/<table>/<hour>/<source_system>/*.parquet.
Results come back as Polars data frames. DuckDB only reads here: PostgreSQL stays the single place the
pipeline writes to, so this never competes with a running load.
"""

from __future__ import annotations

import argparse
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ingestion.landing import ALL_TABLES, hour_key  # noqa: E402
from ingestion.settings import get_settings  # noqa: E402


def connect(landing_dir: Path) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("set timezone = 'UTC'")  # snapshot times are UTC everywhere in the pipeline
    for table in ALL_TABLES:
        pattern = (landing_dir / table / "*" / "*" / "*.parquet").as_posix()
        if (landing_dir / table).is_dir():
            # union_by_name: older files may lack a column added later
            con.execute(f"create view {table} as select * from read_parquet('{pattern}', union_by_name = true)")
    return con


def coverage(con: duckdb.DuckDBPyConnection, days: int) -> pl.DataFrame:
    """Snapshots and rows per source and day, split by source system (live / archive)."""
    return con.sql(
        """
        select date_trunc('day', snapshot_ts) as day, source_system,
               count(distinct source) as sources, count(*) as snapshots, sum(row_count) as rows
        from snapshots
        where snapshot_ts >= now() - to_days(?)
        group by all order by day, source_system
        """,
        params=[days],
    ).pl()


def item_across_realms(con: duckdb.DuckDBPyConnection, item_id: int, hour: datetime | None) -> pl.DataFrame:
    """Asking prices of one item on every collected realm in one snapshot hour (latest hour by default)."""
    # Without --hour the window is open-ended, so the latest snapshot of each realm wins.
    start = hour or datetime(1970, 1, 1, tzinfo=UTC)
    end = start + timedelta(hours=1) if hour else datetime(9999, 1, 1, tzinfo=UTC)
    return con.sql(
        """
        with latest as (
            select connected_realm_id, max(snapshot_ts) as snapshot_ts
            from realm_auctions where item_id = ? and snapshot_ts >= ? and snapshot_ts < ?
            group by 1
        )
        select a.connected_realm_id, a.snapshot_ts, count(*) as listings,
               min(a.buyout / a.quantity) / 1e4 as min_gold,
               median(a.buyout / a.quantity) / 1e4 as median_gold
        from realm_auctions a join latest using (connected_realm_id, snapshot_ts)
        where a.item_id = ? and a.buyout is not null
        group by all order by min_gold
        """,
        params=[item_id, start, end, item_id],
    ).pl()


def main() -> None:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    cov = sub.add_parser("coverage")
    cov.add_argument("--days", type=int, default=3)
    item = sub.add_parser("item")
    item.add_argument("item_id", type=int)
    item.add_argument("--hour", help="UTC hour, e.g. 2026-11-27T18 (default: latest)")
    raw_sql = sub.add_parser("sql")
    raw_sql.add_argument("query")
    args = parser.parse_args()

    landing_dir = get_settings().landing_dir
    con = connect(landing_dir)
    pl.Config.set_tbl_rows(50)
    pl.Config.set_tbl_formatting("ASCII_MARKDOWN")
    sys.stdout.reconfigure(errors="replace")  # the Windows console code page lacks some characters (e.g. µs)
    if args.command == "coverage":
        print(coverage(con, args.days))
    elif args.command == "item":
        hour = datetime.strptime(args.hour, "%Y-%m-%dT%H").replace(tzinfo=UTC) if args.hour else None
        if hour and not (landing_dir / "realm_auctions" / hour_key(hour)).is_dir():
            raise SystemExit(f"no landing folder for {hour:%Y-%m-%d %H}:00")
        print(item_across_realms(con, args.item_id, hour))
    else:
        print(con.sql(args.query).pl())


if __name__ == "__main__":
    main()
