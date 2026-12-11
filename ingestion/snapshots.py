"""Auction house snapshots and their flattening into typed Arrow tables.

A snapshot is one API response body for one source (a connected realm, the region-wide commodity market, or
the WoW Token index). The same parser handles responses fetched live and responses read from the archive drop,
so both land with identical columns.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import UTC, datetime

import pyarrow as pa

COMMODITIES = "commodities"
TOKEN = "token"
REALM_PREFIX = "connected-realm-"

# Who fetched a snapshot: this project's own collector (live) or the earlier external collection (archive).
LIVE = "live"
ARCHIVE = "archive"

TIMESTAMP = pa.timestamp("us", tz="UTC")

# Fixed Arrow schemas: dlt loads Arrow tables as they are (no row-by-row type inference), and live and archive
# snapshots always land with exactly the same columns and types.
REALM_AUCTIONS_SCHEMA = pa.schema(
    [
        ("snapshot_id", pa.string()),
        ("source_system", pa.string()),
        ("snapshot_ts", TIMESTAMP),
        ("connected_realm_id", pa.int32()),
        ("auction_id", pa.int64()),
        ("item_id", pa.int32()),
        ("item_context", pa.int32()),
        ("bonus_lists", pa.string()),  # JSON array as received, null when absent
        ("modifiers", pa.string()),  # JSON array as received, null when absent
        ("pet_species_id", pa.int32()),
        ("pet_level", pa.int32()),
        ("pet_quality_id", pa.int32()),
        ("pet_breed_id", pa.int32()),
        ("buyout", pa.int64()),  # copper, whole listing
        ("bid", pa.int64()),  # copper
        ("quantity", pa.int32()),
        ("time_left", pa.string()),
        ("fetched_at", TIMESTAMP),
    ]
)

COMMODITY_AUCTIONS_SCHEMA = pa.schema(
    [
        ("snapshot_id", pa.string()),
        ("source_system", pa.string()),
        ("snapshot_ts", TIMESTAMP),
        ("auction_id", pa.int64()),
        ("item_id", pa.int32()),
        ("quantity", pa.int32()),
        ("unit_price", pa.int64()),  # copper per unit
        ("time_left", pa.string()),
        ("fetched_at", TIMESTAMP),
    ]
)

TOKEN_PRICE_SCHEMA = pa.schema(
    [
        ("snapshot_id", pa.string()),
        ("source_system", pa.string()),
        ("snapshot_ts", TIMESTAMP),
        ("price", pa.int64()),  # copper
        ("fetched_at", TIMESTAMP),
    ]
)

SNAPSHOTS_SCHEMA = pa.schema(
    [
        ("snapshot_id", pa.string()),
        ("source", pa.string()),
        ("source_system", pa.string()),
        ("snapshot_ts", TIMESTAMP),
        ("fetched_at", TIMESTAMP),
        ("connected_realm_id", pa.int32()),
        ("dataset", pa.string()),
        ("row_count", pa.int64()),
        ("origin", pa.string()),
        ("origin_sha256", pa.string()),
        ("body_bytes", pa.int64()),
    ]
)

DATASET_BY_KIND = {"realm": "realm_auctions", "commodities": "commodity_auctions", "token": "token_price"}


def realm_source(connected_realm_id: int) -> str:
    return f"{REALM_PREFIX}{connected_realm_id}"


def source_kind(source: str) -> str:
    if source == COMMODITIES:
        return "commodities"
    if source == TOKEN:
        return "token"
    if source.startswith(REALM_PREFIX):
        return "realm"
    raise ValueError(f"unknown snapshot source: {source}")


def make_snapshot_id(source: str, snapshot_ts: datetime) -> str:
    """Identity of a Blizzard snapshot: its source and Last-Modified time, independent of who fetched it."""
    return f"{source}@{snapshot_ts.astimezone(UTC):%Y%m%dT%H%M%SZ}"


@dataclass(frozen=True)
class Snapshot:
    source: str
    source_system: str
    snapshot_ts: datetime
    fetched_at: datetime | None
    body: bytes = field(repr=False)
    origin: str
    origin_sha256: str | None = None

    @property
    def snapshot_id(self) -> str:
        return make_snapshot_id(self.source, self.snapshot_ts)

    @property
    def kind(self) -> str:
        return source_kind(self.source)

    @property
    def dataset(self) -> str:
        return DATASET_BY_KIND[self.kind]

    @property
    def connected_realm_id(self) -> int | None:
        return int(self.source.removeprefix(REALM_PREFIX)) if self.kind == "realm" else None

    @property
    def snapshot_hour(self) -> datetime:
        return self.snapshot_ts.astimezone(UTC).replace(minute=0, second=0, microsecond=0)


def _json_or_none(value: object) -> str | None:
    return json.dumps(value, separators=(",", ":")) if value else None


def _realm_table(snapshot: Snapshot, payload: dict) -> pa.Table:
    # Building whole columns at once is several times faster than one dict per auction (up to ~100,000 per realm).
    auctions = payload.get("auctions") or []
    items = [a.get("item") or {} for a in auctions]
    n = len(auctions)
    columns = {
        "snapshot_id": [snapshot.snapshot_id] * n,
        "source_system": [snapshot.source_system] * n,
        "snapshot_ts": [snapshot.snapshot_ts] * n,
        "connected_realm_id": [snapshot.connected_realm_id] * n,
        "auction_id": [a["id"] for a in auctions],
        "item_id": [i["id"] for i in items],
        "item_context": [i.get("context") for i in items],
        "bonus_lists": [_json_or_none(i.get("bonus_lists")) for i in items],
        "modifiers": [_json_or_none(i.get("modifiers")) for i in items],
        "pet_species_id": [i.get("pet_species_id") for i in items],
        "pet_level": [i.get("pet_level") for i in items],
        "pet_quality_id": [i.get("pet_quality_id") for i in items],
        "pet_breed_id": [i.get("pet_breed_id") for i in items],
        "buyout": [a.get("buyout") for a in auctions],
        "bid": [a.get("bid") for a in auctions],
        "quantity": [a["quantity"] for a in auctions],
        "time_left": [a.get("time_left") for a in auctions],
        "fetched_at": [snapshot.fetched_at] * n,
    }
    return pa.table(columns, schema=REALM_AUCTIONS_SCHEMA)


def _commodity_table(snapshot: Snapshot, payload: dict) -> pa.Table:
    auctions = payload.get("auctions") or []
    n = len(auctions)
    columns = {
        "snapshot_id": [snapshot.snapshot_id] * n,
        "source_system": [snapshot.source_system] * n,
        "snapshot_ts": [snapshot.snapshot_ts] * n,
        "auction_id": [a["id"] for a in auctions],
        "item_id": [a["item"]["id"] for a in auctions],
        "quantity": [a["quantity"] for a in auctions],
        "unit_price": [a.get("unit_price") for a in auctions],
        "time_left": [a.get("time_left") for a in auctions],
        "fetched_at": [snapshot.fetched_at] * n,
    }
    return pa.table(columns, schema=COMMODITY_AUCTIONS_SCHEMA)


def _token_table(snapshot: Snapshot, payload: dict) -> pa.Table:
    columns = {
        "snapshot_id": [snapshot.snapshot_id],
        "source_system": [snapshot.source_system],
        "snapshot_ts": [snapshot.snapshot_ts],
        "price": [payload["price"]],
        "fetched_at": [snapshot.fetched_at],
    }
    return pa.table(columns, schema=TOKEN_PRICE_SCHEMA)


_PARSERS = {"realm": _realm_table, "commodities": _commodity_table, "token": _token_table}


def parse_snapshot(snapshot: Snapshot) -> tuple[pa.Table, dict]:
    """Return the snapshot's rows as an Arrow table and its registry row."""
    payload = json.loads(snapshot.body)
    table = _PARSERS[snapshot.kind](snapshot, payload)
    registry = {
        "snapshot_id": snapshot.snapshot_id,
        "source": snapshot.source,
        "source_system": snapshot.source_system,
        "snapshot_ts": snapshot.snapshot_ts,
        "fetched_at": snapshot.fetched_at,
        "connected_realm_id": snapshot.connected_realm_id,
        "dataset": snapshot.dataset,
        "row_count": table.num_rows,
        "origin": snapshot.origin,
        "origin_sha256": snapshot.origin_sha256 or hashlib.sha256(snapshot.body).hexdigest(),
        "body_bytes": len(snapshot.body),
    }
    return table, registry


def token_snapshot_ts(body: bytes) -> datetime:
    """The token index carries its own update time; it is the snapshot time for that source."""
    return datetime.fromtimestamp(json.loads(body)["last_updated_timestamp"] / 1000, tz=UTC)
