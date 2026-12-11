"""Archive drop source (S8): raw API responses copied from an external collector's archive.

Layout: <drop>/<region>/<source>/yyyy/MM/dd/HH/<yyyyMMddTHHmmssZ>.json.gz, where the file name is the
snapshot's Last-Modified time. `_registry/*.csv` holds the collector's snapshot registry (fetch time, SHA-256).
"""

from __future__ import annotations

import csv
import gzip
import hashlib
import os
import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from ingestion.snapshots import ARCHIVE, Snapshot

FILE_NAME = re.compile(r"^(?P<ts>\d{8}T\d{6}Z)\.json\.gz$")


class ChecksumMismatch(Exception):
    pass


@dataclass(frozen=True)
class ArchiveFile:
    source: str
    snapshot_ts: datetime
    path: Path
    relative_path: str


@dataclass(frozen=True)
class RegistryEntry:
    fetched_at: datetime | None
    sha256: str | None


def _parse_ts(value: str) -> datetime:
    return datetime.strptime(value, "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC)


def hours_between(start: datetime, end: datetime) -> list[datetime]:
    """Whole UTC hours in [start, end)."""
    hour = start.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
    hours = []
    while hour < end:
        hours.append(hour)
        hour += timedelta(hours=1)
    return hours


def discover(drop_dir: Path, region: str, start: datetime, end: datetime, sources: set[str]) -> list[ArchiveFile]:
    """Archive files of the given sources whose snapshot time falls in [start, end)."""
    found: list[ArchiveFile] = []
    region_dir = drop_dir / region
    for hour in hours_between(start, end):
        for source in sorted(sources):
            hour_dir = region_dir / source / f"{hour:%Y/%m/%d/%H}"
            if not hour_dir.is_dir():
                continue
            for path in sorted(hour_dir.iterdir()):
                match = FILE_NAME.match(path.name)
                if not match:
                    continue
                snapshot_ts = _parse_ts(match["ts"])
                if start <= snapshot_ts < end:
                    found.append(ArchiveFile(source, snapshot_ts, path, path.relative_to(drop_dir).as_posix()))
    return found


def _subdirs(path: Path) -> list[str]:
    try:
        with os.scandir(path) as entries:
            return [entry.name for entry in entries if entry.is_dir() and entry.name.isdigit()]
    except FileNotFoundError:
        return []


def available_hours(drop_dir: Path, region: str, since: datetime | None = None) -> set[datetime]:
    """Hours that have an archive folder, optionally only from the UTC day of `since` on (drop-folder sensor).

    Lists directory names only: the collector creates an hour folder when it writes that hour's file, and
    reading names is far cheaper than opening every folder on a bind mount.
    """
    first_day = since.astimezone(UTC).date() if since else None
    hours = set()
    region_dir = drop_dir / region
    for source in os.listdir(region_dir) if region_dir.is_dir() else []:
        source_dir = region_dir / source
        for yyyy in _subdirs(source_dir):
            for mm in _subdirs(source_dir / yyyy):
                for dd in _subdirs(source_dir / yyyy / mm):
                    day = datetime(int(yyyy), int(mm), int(dd), tzinfo=UTC)
                    if first_day and day.date() < first_day:
                        continue
                    for hh in _subdirs(source_dir / yyyy / mm / dd):
                        hours.add(day.replace(hour=int(hh)))
    return hours


def load_registry(drop_dir: Path) -> dict[str, RegistryEntry]:
    """Collector registry rows by archive path; later files win."""
    entries: dict[str, RegistryEntry] = {}
    for csv_path in sorted((drop_dir / "_registry").glob("*.csv")):
        with csv_path.open(newline="", encoding="utf-8") as handle:
            for row in csv.DictReader(handle):
                fetched = row.get("fetched_at")
                entries[row["archive_location"]] = RegistryEntry(
                    fetched_at=datetime.fromisoformat(fetched).astimezone(UTC) if fetched else None,
                    sha256=(row.get("archive_sha256") or "").strip() or None,
                )
    return entries


def read_snapshot(archive_file: ArchiveFile, registry: dict[str, RegistryEntry]) -> Snapshot:
    compressed = archive_file.path.read_bytes()
    # The collector stored a SHA-256 of every file; a mismatch means a damaged copy, which must not be loaded.
    entry = registry.get(archive_file.relative_path)
    sha256 = hashlib.sha256(compressed).hexdigest()
    if entry and entry.sha256 and entry.sha256 != sha256:
        raise ChecksumMismatch(f"{archive_file.relative_path}: expected {entry.sha256}, got {sha256}")
    return Snapshot(
        source=archive_file.source,
        source_system=ARCHIVE,
        snapshot_ts=archive_file.snapshot_ts,
        fetched_at=entry.fetched_at if entry else None,
        body=gzip.decompress(compressed),
        origin=archive_file.relative_path,
        origin_sha256=sha256,
    )
