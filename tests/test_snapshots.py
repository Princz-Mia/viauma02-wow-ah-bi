import json
from datetime import UTC, datetime

from ingestion import archive
from ingestion.snapshots import (
    COMMODITY_AUCTIONS_SCHEMA,
    LIVE,
    REALM_AUCTIONS_SCHEMA,
    Snapshot,
    make_snapshot_id,
    parse_snapshot,
    token_snapshot_ts,
)
from tests.conftest import HOUR_10, HOUR_11, SOURCES


def _snapshots(drop_dir):
    files = archive.discover(drop_dir, "eu", HOUR_10, HOUR_11, SOURCES)
    registry = archive.load_registry(drop_dir)
    return {f.source: archive.read_snapshot(f, registry) for f in files}


def test_snapshot_id_is_source_and_last_modified():
    ts = datetime(2026, 11, 25, 10, 22, 59, tzinfo=UTC)
    assert make_snapshot_id("connected-realm-1305", ts) == "connected-realm-1305@20261125T102259Z"


def test_realm_snapshot_flattens_items_and_keeps_json_lists(drop_dir):
    snapshot = _snapshots(drop_dir)["connected-realm-1305"]
    table, registry = parse_snapshot(snapshot)
    assert table.schema == REALM_AUCTIONS_SCHEMA
    rows = table.to_pylist()
    assert {row["connected_realm_id"] for row in rows} == {1305}
    assert all(row["snapshot_id"] == "connected-realm-1305@20261125T102259Z" for row in rows)
    pets = [row for row in rows if row["pet_species_id"] is not None]
    assert pets and all(row["pet_breed_id"] is not None for row in pets)
    assert any(row["bid"] is not None for row in rows)
    with_bonus = [row for row in rows if row["bonus_lists"]]
    assert all(isinstance(json.loads(row["bonus_lists"]), list) for row in with_bonus)
    assert registry["row_count"] == table.num_rows
    assert registry["dataset"] == "realm_auctions"
    assert registry["source_system"] == "archive"


def test_commodity_snapshot_has_unit_price(drop_dir):
    table, registry = parse_snapshot(_snapshots(drop_dir)["commodities"])
    assert table.schema == COMMODITY_AUCTIONS_SCHEMA
    assert table.num_rows == 20
    assert all(price > 0 for price in table["unit_price"].to_pylist())
    assert registry["connected_realm_id"] is None


def test_token_snapshot_time_comes_from_payload(token_body):
    ts = token_snapshot_ts(token_body)
    snapshot = Snapshot("token", LIVE, ts, ts, token_body, "https://example/token")
    table, registry = parse_snapshot(snapshot)
    assert table.to_pylist()[0]["price"] == 4849180000
    assert registry["dataset"] == "token_price"
    assert ts.year == 2026
