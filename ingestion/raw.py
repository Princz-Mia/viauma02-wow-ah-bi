"""Raw layer: load landing Parquet files of the given hours into PostgreSQL with dlt.

Live and archive copies of the same Blizzard snapshot share a snapshot id; the live copy wins. Snapshots that
are already in raw (with the winning source system) are skipped, so re-running an hour is cheap and idempotent.
"""

from __future__ import annotations

import os
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

import dlt
import psycopg2
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from dlt.destinations import postgres
from dlt.sources.filesystem import FileItemDict, filesystem

from ingestion.landing import REGISTRY_TABLE, SNAPSHOT_TABLES, hour_key, read_hour
from ingestion.settings import PROJECT_ROOT
from ingestion.snapshots import ARCHIVE, LIVE

PARTITIONED_TABLES = ("realm_auctions", "commodity_auctions")
# When both collectors captured the same snapshot, the copy fetched by this project's own pipeline is kept.
SYSTEM_PRIORITY = {LIVE: 2, ARCHIVE: 1}
DDL_DIR = PROJECT_ROOT / "sql" / "raw"


@dataclass
class RawLoadResult:
    snapshots_loaded: int = 0
    snapshots_skipped: int = 0
    rows: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    by_system: dict[str, int] = field(default_factory=lambda: defaultdict(int))


def apply_ddl(conn) -> None:
    with conn.cursor() as cur:
        for path in sorted(DDL_DIR.glob("*.sql")):
            cur.execute(path.read_text(encoding="utf-8"))
    conn.commit()


def ensure_daily_partitions(conn, days: set[datetime]) -> None:
    with conn.cursor() as cur:
        for table in PARTITIONED_TABLES:
            for day in sorted(days):
                start = day.astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
                end = start + timedelta(days=1)
                cur.execute(
                    f"CREATE TABLE IF NOT EXISTS raw.{table}_p{start:%Y%m%d} PARTITION OF raw.{table} "
                    "FOR VALUES FROM (%s) TO (%s)",
                    (start, end),
                )
    conn.commit()


def drop_partitions_before(conn, cutoff: datetime) -> list[str]:
    """Retention: drop whole daily partitions that end on or before the cutoff."""
    dropped = []
    with conn.cursor() as cur:
        for table in PARTITIONED_TABLES:
            cur.execute(
                "SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid "
                "JOIN pg_class p ON p.oid = i.inhparent JOIN pg_namespace n ON n.oid = p.relnamespace "
                "WHERE n.nspname = 'raw' AND p.relname = %s",
                (table,),
            )
            for (name,) in cur.fetchall():
                day = datetime.strptime(name.rsplit("_p", 1)[1], "%Y%m%d").replace(tzinfo=UTC)
                if day + timedelta(days=1) <= cutoff:
                    cur.execute(f"DROP TABLE raw.{name}")
                    dropped.append(name)
    conn.commit()
    return dropped


def _winners(landing_dir: Path, hour: datetime) -> dict[str, dict]:
    """Registry row of the winning copy of every snapshot that landed in this hour."""
    winners: dict[str, dict] = {}
    for system in (ARCHIVE, LIVE):
        registry = read_hour(landing_dir, REGISTRY_TABLE, hour, system)
        if registry is None:
            continue
        for row in registry.to_pylist():
            current = winners.get(row["snapshot_id"])
            if current is None or SYSTEM_PRIORITY[system] > SYSTEM_PRIORITY[current["source_system"]]:
                winners[row["snapshot_id"]] = row
    return winners


def _loaded(conn, start: datetime, end: datetime) -> dict[str, str]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT snapshot_id, source_system FROM raw.snapshots WHERE snapshot_ts >= %s AND snapshot_ts < %s",
            (start, end),
        )
        return dict(cur.fetchall())


def _delete_snapshots(conn, snapshot_ids: list[str], start: datetime, end: datetime) -> None:
    with conn.cursor() as cur:
        for table in (*SNAPSHOT_TABLES, REGISTRY_TABLE):
            cur.execute(
                f"DELETE FROM raw.{table} WHERE snapshot_ts >= %s AND snapshot_ts < %s AND snapshot_id = ANY(%s)",
                (start, end, snapshot_ids),
            )
    conn.commit()


@dlt.transformer
def _read_selected(items: list[FileItemDict], keep: dict[str, str]):
    """Read landing Parquet files and keep only the winning copy of the selected snapshots."""
    wanted = pa.array([f"{snapshot_id}|{system}" for snapshot_id, system in keep.items()])
    for item in items:
        with item.open() as handle:
            table = pq.read_table(handle)
        key = pc.binary_join_element_wise(table["snapshot_id"], table["source_system"], "|")
        selected = table.filter(pc.is_in(key, value_set=wanted))
        if selected.num_rows:
            yield selected


def select_snapshots(
    landing_dir: Path, hours: list[datetime], loaded: dict[str, str], force: bool, result: RawLoadResult
) -> dict[str, str]:
    """Snapshot id -> source system to load: winners not yet in raw with the same source system."""
    keep: dict[str, str] = {}
    for hour in hours:
        for snapshot_id, row in _winners(landing_dir, hour).items():
            if force or loaded.get(snapshot_id) != row["source_system"]:
                keep[snapshot_id] = row["source_system"]
                result.by_system[row["source_system"]] += 1
            else:
                result.snapshots_skipped += 1
    return keep


def load_hours(
    hours: list[datetime], landing_dir: Path, pg_url: str, pipelines_dir: Path, force: bool = False
) -> RawLoadResult:
    result = RawLoadResult()
    if not hours:
        return result
    start, end = min(hours), max(hours) + timedelta(hours=1)
    conn = psycopg2.connect(pg_url)
    try:
        apply_ddl(conn)
        ensure_daily_partitions(conn, {hour.replace(hour=0) for hour in hours})
        loaded = _loaded(conn, start, end)
        keep = select_snapshots(landing_dir, hours, loaded, force, result)
        # A snapshot loaded earlier from the archive and now available live: its archive rows go first.
        replace = [snapshot_id for snapshot_id in keep if snapshot_id in loaded]
        if replace:
            _delete_snapshots(conn, replace, start, end)
    finally:
        conn.close()
    if not keep:
        return result

    # Arrow tables keep their own columns; only the load id is added for lineage.
    os.environ["NORMALIZE__PARQUET_NORMALIZER__ADD_DLT_LOAD_ID"] = "true"
    bucket = landing_dir.resolve().as_uri()
    resources = []
    for table in (*SNAPSHOT_TABLES, REGISTRY_TABLE):
        for hour in hours:
            files = filesystem(bucket_url=bucket, file_glob=f"{table}/{hour_key(hour)}/*/*.parquet")
            resource = (files | _read_selected(keep=keep)).with_name(f"{table}_{hour_key(hour)}")
            resource.apply_hints(table_name=table, write_disposition="append")
            resources.append(resource)
    pipeline = dlt.pipeline(
        pipeline_name="raw_snapshots",
        # The tables come from sql/raw (partitioned, with our own indexes); dlt must not add unique indexes.
        destination=postgres(credentials=pg_url, create_indexes=False),
        dataset_name="raw",
        pipelines_dir=str(pipelines_dir),
    )
    # CSV files are loaded with PostgreSQL COPY, the fastest bulk path (about 1.2 M rows per snapshot hour).
    info = pipeline.run(resources, loader_file_format="csv")
    info.raise_on_failed_jobs()
    for name, count in (pipeline.last_trace.last_normalize_info.row_counts or {}).items():
        if not name.startswith("_dlt"):
            result.rows[name] += count
    result.snapshots_loaded = len(keep)
    return result
