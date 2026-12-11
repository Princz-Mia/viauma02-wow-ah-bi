"""J11 maintenance: retention of raw snapshot data (Blizzard API terms: at most 30 days) and table upkeep.

Derived aggregates (intermediate, marts) are kept; raw partitions, landing hours and archive-drop files older
than the retention window are removed.
"""

import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path

import dagster as dg
import psycopg2

from ingestion import raw
from ingestion.settings import get_settings

TRANSFORMED_TABLES = (
    "intermediate.int_realm_listings_hourly",
    "intermediate.int_commodity_hourly",
    "intermediate.int_auction_lifecycle",
    "marts.fact_listing_daily",
    "marts.fact_item_daily_sales",
    "marts.fact_auction_lifecycle",
    "marts.fact_commodity_hourly",
    "analytics.fact_arbitrage_opportunity",
)


class RetentionConfig(dg.Config):
    retention_days: int = 30


def _hour_dirs_before(root: Path, cutoff: datetime) -> list[Path]:
    """Landing hour folders (<table>/<yyyyMMddTHH>) older than the cutoff."""
    old = []
    for table_dir in root.iterdir() if root.is_dir() else []:
        if not table_dir.is_dir() or table_dir.name.startswith("_"):
            continue
        for hour_dir in table_dir.iterdir():
            try:
                hour = datetime.strptime(hour_dir.name, "%Y%m%dT%H").replace(tzinfo=UTC)
            except ValueError:
                continue
            if hour < cutoff:
                old.append(hour_dir)
    return old


def _archive_days_before(drop_dir: Path, region: str, cutoff: datetime) -> list[Path]:
    """Archive-drop day folders (<region>/<source>/yyyy/MM/dd) older than the cutoff day."""
    old = []
    for day_dir in (drop_dir / region).glob("*/[0-9]*/[0-9]*/[0-9]*"):
        yyyy, mm, dd = day_dir.parts[-3:]
        if datetime(int(yyyy), int(mm), int(dd), tzinfo=UTC) + timedelta(days=1) <= cutoff:
            old.append(day_dir)
    return old


@dg.asset(
    key=dg.AssetKey(["ops", "raw_retention"]),
    group_name="ops",
    deps=[dg.AssetKey(["raw", table]) for table in ("realm_auctions", "commodity_auctions")],
    kinds={"postgres"},
    description="Drops raw partitions, landing hours and archive files older than the retention window; VACUUM.",
)
def raw_retention(context: dg.AssetExecutionContext, config: RetentionConfig) -> dg.MaterializeResult:
    settings = get_settings()
    cutoff = (datetime.now(UTC) - timedelta(days=config.retention_days)).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    conn = psycopg2.connect(settings.pg_url("loader"))
    try:
        # Dropping a whole day partition is instant and frees the disk at once; a DELETE of ~25 M rows would not.
        dropped = raw.drop_partitions_before(conn, cutoff)
        with conn.cursor() as cur:
            for table in ("snapshots", "token_price"):
                cur.execute(f"DELETE FROM raw.{table} WHERE snapshot_ts < %s", (cutoff,))
        conn.commit()
        conn.autocommit = True
        with conn.cursor() as cur:
            for table in ("realm_auctions", "commodity_auctions", "snapshots", "token_price"):
                cur.execute(f"VACUUM (ANALYZE) raw.{table}")
            cur.execute(
                "SELECT c.relname, pg_total_relation_size(c.oid) FROM pg_class c "
                "JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'raw' AND c.relkind IN ('r', 'p')"
            )
            sizes = dict(cur.fetchall())
    finally:
        conn.close()
    # Hourly delete+insert leaves dead rows in the incremental dbt tables; their owner vacuums them.
    transformer = psycopg2.connect(settings.pg_url("transformer"))
    transformer.autocommit = True
    try:
        with transformer.cursor() as cur:
            for table in TRANSFORMED_TABLES:
                cur.execute(f"VACUUM (ANALYZE) {table}")
    finally:
        transformer.close()
    landing_hours = _hour_dirs_before(settings.landing_dir, cutoff)
    archive_days = _archive_days_before(settings.archive_drop_dir, settings.region, cutoff)
    for path in [*landing_hours, *archive_days]:
        shutil.rmtree(path, ignore_errors=True)
    context.log.info(f"cutoff {cutoff:%Y-%m-%d}: dropped {len(dropped)} partitions")
    return dg.MaterializeResult(
        metadata={
            "cutoff": cutoff.isoformat(),
            "partitions_dropped": dg.MetadataValue.json(dropped),
            "landing_hours_deleted": len(landing_hours),
            "archive_days_deleted": len(archive_days),
            "raw_size_mb": round(sum(sizes.values()) / 1e6, 1),
        }
    )
