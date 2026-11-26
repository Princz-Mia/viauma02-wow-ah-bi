"""Landing zone: snapshots flattened to Parquet with dlt's filesystem destination.

Layout: data/landing/<table>/<yyyyMMddTHH>/<source_system>/<load_id>.<file_id>.parquet, where the hour is the
snapshot's Last-Modified hour. Writing an hour again first removes that hour's files of the same source system,
so re-running a partition never duplicates rows.
"""

from __future__ import annotations

import shutil
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import dlt
import pyarrow as pa
import pyarrow.parquet as pq
from dlt.destinations import filesystem

from ingestion.snapshots import (
    COMMODITY_AUCTIONS_SCHEMA,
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
        resources = [
            dlt.resource(pa.concat_tables(parts), name=name, write_disposition="append")
            for name, parts in tables.items()
        ]
        resources.append(
            dlt.resource(
                pa.Table.from_pylist(registry_rows, schema=SNAPSHOTS_SCHEMA),
                name=REGISTRY_TABLE,
                write_disposition="append",
            )
        )
        _clear_hour(landing_dir, hour, source_system)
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
        pipeline.run(resources, loader_file_format="parquet")
        result.hours.append(hour)
        result.snapshots += len(registry_rows)
        for name, parts in tables.items():
            result.rows[name] += sum(part.num_rows for part in parts)
    return result


def read_hour(landing_dir: Path, table: str, hour: datetime, source_system: str) -> pa.Table | None:
    """All landing rows of one table, hour and source system (None when nothing landed)."""
    directory = hour_dir(landing_dir, table, hour, source_system)
    files = sorted(directory.glob("*.parquet")) if directory.is_dir() else []
    if not files:
        return None
    return pa.concat_tables([pq.read_table(path) for path in files], promote_options="default")
