import shutil
from datetime import UTC, datetime

import pytest

from ingestion import archive
from tests.conftest import HOUR_10, HOUR_11, SOURCES


def test_discover_finds_files_of_the_requested_hours(drop_dir):
    files = archive.discover(drop_dir, "eu", HOUR_10, HOUR_11, SOURCES)
    assert {f.source for f in files} == SOURCES
    assert all(f.snapshot_ts.hour == 10 for f in files)
    assert len(archive.discover(drop_dir, "eu", HOUR_10, HOUR_11.replace(hour=12), SOURCES)) == 6


def test_available_hours_lists_hour_folders(drop_dir):
    assert archive.available_hours(drop_dir, "eu") == {HOUR_10, HOUR_11}
    assert archive.available_hours(drop_dir, "eu", since=datetime(2026, 11, 26, tzinfo=UTC)) == set()


def test_registry_provides_fetch_time_and_checksum(drop_dir):
    files = archive.discover(drop_dir, "eu", HOUR_10, HOUR_11, {"commodities"})
    snapshot = archive.read_snapshot(files[0], archive.load_registry(drop_dir))
    assert snapshot.fetched_at == datetime(2026, 11, 25, 10, 40, 0, 500000, tzinfo=UTC)
    assert snapshot.body.startswith(b"{")


def test_checksum_mismatch_is_rejected(drop_dir, tmp_path):
    copy = tmp_path / "drop"
    shutil.copytree(drop_dir, copy)
    target = next((copy / "eu" / "commodities").rglob("*.json.gz"))
    target.write_bytes(target.read_bytes() + b"corrupt")
    files = archive.discover(copy, "eu", HOUR_10, HOUR_11, {"commodities"})
    with pytest.raises(archive.ChecksumMismatch):
        archive.read_snapshot(files[0], archive.load_registry(copy))
