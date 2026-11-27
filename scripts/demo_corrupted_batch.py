"""Demo: a corrupted snapshot is blocked by the GX landing check and never reaches raw or the marts.

    uv run python scripts/demo_corrupted_batch.py inject  [--hour 2026-11-26T19] [--realm 1305]
    -> in Dagster: materialize landing/archive_snapshots + raw for that hour (partition 2026-11-26-19:00)
       gx_landing_quality fails, raw_snapshots is skipped, raw and marts keep the last good data
    uv run python scripts/demo_corrupted_batch.py cleanup
    -> removes the planted file; materialize the hour again to restore its landing files

The planted file is a copy of a real archived snapshot of that realm and hour, 30 seconds newer (so it is a
separate snapshot), with 70 % of the auctions missing (a truncated download) and duplicated auction ids.
"""

import argparse
import csv
import gzip
import hashlib
import json
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ingestion.archive import FILE_NAME, available_hours  # noqa: E402
from ingestion.settings import get_settings  # noqa: E402

REGISTRY_NAME = "zz_demo_corrupted.csv"
MARKER_NAME = "_demo_corrupted.json"


def inject(hour: datetime | None, realm_id: int) -> None:
    settings = get_settings()
    drop = settings.archive_drop_dir
    source = f"connected-realm-{realm_id}"
    hour = hour or max(
        h
        for h in available_hours(drop, settings.region)
        if (drop / settings.region / source / f"{h:%Y/%m/%d/%H}").is_dir()
    )
    hour_dir = drop / settings.region / source / f"{hour:%Y/%m/%d/%H}"
    originals = sorted(p for p in hour_dir.glob("*.json.gz") if FILE_NAME.match(p.name))
    if not originals:
        raise SystemExit(f"no archived snapshot for {source} at {hour:%Y-%m-%d %H}:00")
    original = originals[0]
    snapshot_ts = datetime.strptime(original.name[:16], "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC)
    payload = json.loads(gzip.decompress(original.read_bytes()))
    auctions = payload["auctions"]
    kept = auctions[: max(1, len(auctions) * 3 // 10)]
    payload["auctions"] = kept + kept[:50]  # truncated, and 50 duplicated auction ids
    corrupted_ts = snapshot_ts + timedelta(seconds=30)
    target = hour_dir / f"{corrupted_ts:%Y%m%dT%H%M%SZ}.json.gz"
    data = gzip.compress(json.dumps(payload).encode())
    target.write_bytes(data)
    relative = target.relative_to(drop).as_posix()
    with (drop / "_registry" / REGISTRY_NAME).open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(
            [
                "id",
                "region",
                "source",
                "last_modified",
                "fetched_at",
                "archive_location",
                "archive_bytes",
                "archive_sha256",
            ]
        )
        writer.writerow(
            [
                "0",
                settings.region,
                source,
                corrupted_ts.isoformat(),
                (corrupted_ts + timedelta(minutes=17)).isoformat(),
                relative,
                len(data),
                hashlib.sha256(data).hexdigest(),
            ]
        )
    (drop / MARKER_NAME).write_text(json.dumps({"file": relative, "hour": hour.isoformat()}))
    print(f"planted {relative}: {len(kept) + 50} rows instead of {len(auctions)}, 50 duplicated auction ids")
    print(f"now materialize partition {hour:%Y-%m-%d-%H}:00 of job archive_ingest in Dagster")


def cleanup() -> None:
    settings = get_settings()
    drop = settings.archive_drop_dir
    marker = drop / MARKER_NAME
    if not marker.exists():
        raise SystemExit("nothing planted")
    info = json.loads(marker.read_text())
    (drop / info["file"]).unlink(missing_ok=True)
    (drop / "_registry" / REGISTRY_NAME).unlink(missing_ok=True)
    marker.unlink()
    hour = datetime.fromisoformat(info["hour"])
    print(f"removed {info['file']}; materialize partition {hour:%Y-%m-%d-%H}:00 again to restore its landing files")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["inject", "cleanup"])
    parser.add_argument("--hour", help="UTC hour, e.g. 2026-11-26T19 (default: latest archived hour)")
    parser.add_argument("--realm", type=int, default=1305)
    args = parser.parse_args()
    if args.action == "inject":
        hour = datetime.strptime(args.hour, "%Y-%m-%dT%H").replace(tzinfo=UTC) if args.hour else None
        inject(hour, args.realm)
    else:
        cleanup()


if __name__ == "__main__":
    main()
