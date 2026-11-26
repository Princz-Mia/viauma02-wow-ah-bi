import pyarrow.compute as pc

from ingestion import archive, landing, raw
from ingestion.snapshots import LIVE, Snapshot
from quality.landing_checks import LandingValidator
from tests.conftest import HOUR_10, HOUR_11, REALMS, SOURCES

TABLES = ("realm_auctions", "commodity_auctions", "snapshots")


def _land(drop_dir, tmp_path):
    files = archive.discover(drop_dir, "eu", HOUR_10, HOUR_11.replace(hour=12), SOURCES)
    registry = archive.load_registry(drop_dir)
    snapshots = [archive.read_snapshot(f, registry) for f in files]
    landing_dir = tmp_path / "data" / "landing"
    result = landing.write_snapshots(snapshots, landing_dir, tmp_path / "dlt", "archive")
    return landing_dir, snapshots, result


def test_landing_writes_one_folder_per_hour_and_is_idempotent(drop_dir, tmp_path):
    landing_dir, snapshots, result = _land(drop_dir, tmp_path)
    assert result.hours == [HOUR_10, HOUR_11]
    assert result.snapshots == 6
    first = landing.read_hour(landing_dir, "realm_auctions", HOUR_10, "archive").num_rows
    landing.write_snapshots(snapshots, landing_dir, tmp_path / "dlt", "archive")
    assert landing.read_hour(landing_dir, "realm_auctions", HOUR_10, "archive").num_rows == first


def test_live_copy_wins_over_archive(drop_dir, tmp_path):
    landing_dir, snapshots, _ = _land(drop_dir, tmp_path)
    archived = next(s for s in snapshots if s.source == "commodities" and s.snapshot_hour == HOUR_10)
    live_copy = Snapshot(archived.source, LIVE, archived.snapshot_ts, archived.fetched_at, archived.body, "api")
    landing.write_snapshots([live_copy], landing_dir, tmp_path / "dlt", LIVE)

    keep = raw.select_snapshots(landing_dir, [HOUR_10], {}, False, raw.RawLoadResult())
    assert keep[archived.snapshot_id] == LIVE
    assert sum(1 for system in keep.values() if system == "archive") == 2

    already_live = {archived.snapshot_id: LIVE}
    assert archived.snapshot_id not in raw.select_snapshots(
        landing_dir, [HOUR_10], already_live, False, raw.RawLoadResult()
    )
    loaded_as_archive = {archived.snapshot_id: "archive"}
    keep = raw.select_snapshots(landing_dir, [HOUR_10], loaded_as_archive, False, raw.RawLoadResult())
    assert keep[archived.snapshot_id] == LIVE


def test_gx_check_passes_good_and_blocks_corrupted_hour(drop_dir, tmp_path):
    landing_dir, _, _ = _land(drop_dir, tmp_path)
    tables = {t: landing.read_hour(landing_dir, t, HOUR_10, "archive") for t in TABLES}
    reference = {row["source"]: row["row_count"] for row in tables["snapshots"].to_pylist()}
    validator = LandingValidator(REALMS)
    assert validator.validate_hour(HOUR_10, tables, reference).success

    realm = tables["realm_auctions"]
    corrupted = dict(tables)
    index = realm.schema.get_field_index("buyout")
    corrupted["realm_auctions"] = realm.set_column(index, "buyout", pc.multiply(realm["buyout"], -1))
    outcome = validator.validate_hour(HOUR_10, corrupted, reference)
    assert not outcome.success
    assert any("buyout" in failure for failure in outcome.failures)

    inflated = {source: count * 4 for source, count in reference.items()}
    truncated = validator.validate_hour(HOUR_10, tables, inflated)
    assert any("row_count_ratio" in failure for failure in truncated.failures)
