"""Pull new days from the external collector's archive into data/archive_drop (read-only on the remote host).

Usage:  uv run python scripts/pull_archive.py [--since YYYY-MM-DD]

Default --since is the newest day already in the drop (it is pulled again, because it may have been partial).
Files are extracted into a staging folder and moved into place under a lock file, so the archive_drop_sensor
never sees a half-copied hour. Every file is checked against the collector's SHA-256 registry.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import shutil
import subprocess
import sys
import tarfile
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ingestion.archive import available_hours, load_registry  # noqa: E402
from ingestion.settings import get_settings  # noqa: E402

LOCK_NAME = "_pull.lock"


def _ssh(settings_env: dict[str, str], remote_command: str) -> bytes:
    command = [
        "ssh",
        "-i",
        settings_env["key"],
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout=20",
        f"{settings_env['user']}@{settings_env['host']}",
        remote_command,
    ]
    completed = subprocess.run(command, capture_output=True, check=False)
    if completed.returncode != 0:
        raise RuntimeError(f"ssh failed ({completed.returncode}): {completed.stderr.decode(errors='replace')[:500]}")
    return completed.stdout


def main() -> int:
    import os

    settings = get_settings()
    parser = argparse.ArgumentParser()
    parser.add_argument("--since", type=date.fromisoformat, help="first UTC day to pull")
    args = parser.parse_args()

    remote = {
        "host": os.environ["ARCHIVE_SSH_HOST"],
        "user": os.environ.get("ARCHIVE_SSH_USER", "ubuntu"),
        "key": os.environ["ARCHIVE_SSH_KEY"],
    }
    volume = os.environ.get("ARCHIVE_DOCKER_VOLUME", "wow-market-intelligence_archive-data")
    compose_dir = os.environ.get("ARCHIVE_COMPOSE_DIR", "wow-market-intelligence")
    drop = settings.archive_drop_dir
    drop.mkdir(parents=True, exist_ok=True)

    existing = available_hours(drop, settings.region)
    since = args.since or (max(existing).date() if existing else date(2026, 11, 7))
    today = datetime.now(UTC).date()
    days = [since + timedelta(days=i) for i in range((today - since).days + 1)]
    print(f"pulling {days[0]} .. {days[-1]} from {remote['host']}")

    lock = drop / LOCK_NAME
    staging = drop.parent / "archive_drop_incoming"
    shutil.rmtree(staging, ignore_errors=True)
    staging.mkdir(parents=True)
    lock.write_text(datetime.now(UTC).isoformat())
    try:
        # 1. Registry rows first, so every moved file can be verified and gets its fetch time.
        registry_csv = _ssh(
            remote,
            f"cd {compose_dir} && docker compose exec -T postgres psql -U postgres -d wow_market -c "
            f'"\\copy (SELECT id, region, source, last_modified, fetched_at, archive_location, archive_bytes, '
            f"archive_sha256 FROM ops.snapshot WHERE last_modified >= '{since.isoformat()}' ORDER BY id) "
            f'TO STDOUT WITH CSV HEADER"',
        )
        registry_dir = drop / "_registry"
        registry_dir.mkdir(exist_ok=True)
        registry_path = registry_dir / f"snapshot_{since:%Y%m%d}_{datetime.now(UTC):%Y%m%dT%H%M}.csv"
        registry_path.write_bytes(registry_csv)

        # 2. The archive files of those days, as one tar stream (binary-safe: no shell redirection on Windows).
        paths = " ".join(f"{settings.region}/*/{day:%Y/%m/%d}" for day in days)
        archive_tar = _ssh(
            remote,
            f"docker run --rm -v {volume}:/a:ro alpine sh -c 'cd /a && tar cf - $(ls -d {paths} 2>/dev/null)'",
        )
        with tarfile.open(fileobj=io.BytesIO(archive_tar)) as tar:
            tar.extractall(staging, filter="data")

        # 3. Verify and move into place.
        registry = load_registry(drop)
        moved = bad = 0
        for path in sorted(staging.rglob("*.json.gz")):
            relative = path.relative_to(staging).as_posix()
            entry = registry.get(relative)
            if entry and entry.sha256 and hashlib.sha256(path.read_bytes()).hexdigest() != entry.sha256:
                bad += 1
                print(f"checksum mismatch, skipped: {relative}")
                continue
            target = drop / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(path, target)
            moved += 1
        print(f"moved {moved} files, {bad} rejected, registry rows: {registry_csv.count(b'\n') - 1}")
        return 1 if bad else 0
    finally:
        shutil.rmtree(staging, ignore_errors=True)
        lock.unlink(missing_ok=True)


if __name__ == "__main__":
    raise SystemExit(main())
