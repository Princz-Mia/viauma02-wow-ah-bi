"""Landing zone: snapshots flattened to Parquet with dlt's filesystem destination.

Layout: data/landing/<table>/<yyyyMMddTHH>/<source_system>/<load_id>.<file_id>.parquet, where the hour is the
snapshot's Last-Modified hour. An hour folder is always rewritten as a whole, so re-running a partition never
duplicates rows. An archive run lands the complete hour from the drop, so it replaces the folder. A live run gets
only what changed since the last request (e.g. just a new token price at :55), so the rows of other snapshots
already in that live hour are carried over.
"""

from __future__ import annotations

import shutil
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import dlt
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from dlt.destinations import filesystem

from ingestion.snapshots import (
    COMMODITY_AUCTIONS_SCHEMA,
    LIVE,
    REALM_AUCTIONS_SCHEMA,
    SNAPSHOTS_SCHEMA,
    TOKEN_PRICE_SCHEMA,
    Snapshot,
    parse_snapshot,
)

DATASET = "landing"
SNAPSHOT_TABLES = {
    "realm_auctions": REALM_AUCTIONS_SCHEMA,
    "commodity_auctions": COMMODITY_AUCTIONS_SCHEMA,
    "token_price": TOKEN_PRICE_SCHEMA,
}
REGISTRY_TABLE = "snapshots"
ALL_TABLES = (*SNAPSHOT_TABLES, REGISTRY_TABLE)


def hour_key(hour: datetime) -> str:
    return f"{hour.astimezone(UTC):%Y%m%dT%H}"


def hour_dir(landing_dir: Path, table: str, hour: datetime, source_system: str) -> Path:
    return landing_dir / table / hour_key(hour) / source_system


@dataclass
class LandingResult:
    hours: list[datetime] = field(default_factory=list)
    snapshots: int = 0
    rows: dict[str, int] = field(default_factory=lambda: defaultdict(int))


def _clear_hour(landing_dir: Path, hour: datetime, source_system: str) -> None:
    for table in ALL_TABLES:
        shutil.rmtree(hour_dir(landing_dir, table, hour, source_system), ignore_errors=True)


def _carried_over(landing_dir: Path, hour: datetime, source_system: str, rewritten: set[str]) -> dict[str, pa.Table]:
    """Rows already landed in this hour that belong to snapshots not being written again."""
    schemas = {**SNAPSHOT_TABLES, REGISTRY_TABLE: SNAPSHOTS_SCHEMA}
    rewritten_ids = pa.array(sorted(rewritten), type=pa.string())
    kept = {}
    for table, schema in schemas.items():
        existing = read_hour(landing_dir, table, hour, source_system)
        if existing is None:
            continue
        rows = existing.filter(pc.invert(pc.is_in(existing["snapshot_id"], value_set=rewritten_ids)))
        if rows.num_rows:
            kept[table] = rows.select(schema.names).cast(schema)
    return kept


def _rewrite_hour(
    landing_dir: Path, pipelines_dir: Path, source_system: str, hour: datetime, tables: dict[str, pa.Table]
) -> None:
    """Replace one hour folder of a source system with the given tables (one dlt load)."""
    _clear_hour(landing_dir, hour, source_system)
    if not tables:
        return
    destination = filesystem(
        bucket_url=landing_dir.parent.resolve().as_uri(),
        layout="{table_name}/{snapshot_hour}/{source_system}/{load_id}.{file_id}.{ext}",
        extra_placeholders={"snapshot_hour": hour_key(hour), "source_system": source_system},
    )
    pipeline = dlt.pipeline(
        pipeline_name=f"landing_{source_system}",
        destination=destination,
        dataset_name=DATASET,
        pipelines_dir=str(pipelines_dir),
    )
    resources = [dlt.resource(table, name=name, write_disposition="append") for name, table in tables.items()]
    pipeline.run(resources, loader_file_format="parquet")


def discard_snapshots(snapshots: list[Snapshot], landing_dir: Path, pipelines_dir: Path, source_system: str) -> None:
    """Take snapshots out of landing again (a batch that failed its check), keeping the rest of their hours.

    Otherwise a later raw load of the same hour (a retry, or the next live run, which also loads the previous
    hour) would still pick up the rejected rows.
    """
    by_hour: dict[datetime, set[str]] = defaultdict(set)
    for snapshot in snapshots:
        by_hour[snapshot.snapshot_hour].add(snapshot.snapshot_id)
    for hour, snapshot_ids in by_hour.items():
        kept = _carried_over(landing_dir, hour, source_system, snapshot_ids)
        _rewrite_hour(landing_dir, pipelines_dir, source_system, hour, kept)


def write_snapshots(
    snapshots: list[Snapshot], landing_dir: Path, pipelines_dir: Path, source_system: str
) -> LandingResult:
    """Write snapshots to landing, one dlt load per snapshot hour."""
    result = LandingResult()
    by_hour: dict[datetime, list[Snapshot]] = defaultdict(list)
    for snapshot in snapshots:
        if snapshot.source_system != source_system:
            raise ValueError(f"{snapshot.snapshot_id} is {snapshot.source_system}, expected {source_system}")
        by_hour[snapshot.snapshot_hour].append(snapshot)

    for hour in sorted(by_hour):
        tables: dict[str, list[pa.Table]] = defaultdict(list)
        registry_rows = []
        for snapshot in by_hour[hour]:
            table, registry = parse_snapshot(snapshot)
            tables[snapshot.dataset].append(table)
            registry_rows.append(registry)
        new_rows = {name: sum(part.num_rows for part in parts) for name, parts in tables.items()}
        registry = pa.Table.from_pylist(registry_rows, schema=SNAPSHOTS_SCHEMA)
        # Live only: read what is already there before the folder is cleared, and write it back with the new rows.
        new_ids = {row["snapshot_id"] for row in registry_rows}
        previous = _carried_over(landing_dir, hour, source_system, new_ids) if source_system == LIVE else {}
        for name, rows in previous.items():
            if name == REGISTRY_TABLE:
                registry = pa.concat_tables([rows, registry])
            else:
                tables[name].insert(0, rows)
        hour_tables = {name: pa.concat_tables(parts) for name, parts in tables.items()}
        hour_tables[REGISTRY_TABLE] = registry
        _rewrite_hour(landing_dir, pipelines_dir, source_system, hour, hour_tables)
        result.hours.append(hour)
        result.snapshots += len(registry_rows)
        for name, count in new_rows.items():
            result.rows[name] += count
    return result


def read_hour(landing_dir: Path, table: str, hour: datetime, source_system: str) -> pa.Table | None:
    """All landing rows of one table, hour and source system (None when nothing landed)."""
    directory = hour_dir(landing_dir, table, hour, source_system)
    files = sorted(directory.glob("*.parquet")) if directory.is_dir() else []
    if not files:
        return None
    return pa.concat_tables([pq.read_table(path) for path in files], promote_options="default")
