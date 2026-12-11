"""Live source (S1–S3): the current auction house and WoW Token state from the Blizzard API.

The API serves only the current snapshot, so a past hour can never be fetched again. Conditional requests
(If-Modified-Since) skip snapshots that were already captured.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

from ingestion.blizzard import BlizzardClient
from ingestion.snapshots import COMMODITIES, LIVE, TOKEN, Snapshot, realm_source, token_snapshot_ts


def source_paths(connected_realm_ids: tuple[int, ...]) -> dict[str, str]:
    paths = {COMMODITIES: "/data/wow/auctions/commodities", TOKEN: "/data/wow/token/index"}
    for realm_id in connected_realm_ids:
        paths[realm_source(realm_id)] = f"/data/wow/connected-realm/{realm_id}/auctions"
    return paths


class LastModifiedState:
    """Last captured snapshot time per source, kept in a small JSON file for conditional requests."""

    def __init__(self, path: Path) -> None:
        self._path = path
        self._values: dict[str, str] = json.loads(path.read_text()) if path.exists() else {}

    def get(self, source: str) -> datetime | None:
        value = self._values.get(source)
        return datetime.fromisoformat(value) if value else None

    def set(self, source: str, value: datetime) -> None:
        self._values[source] = value.astimezone(UTC).isoformat()

    def save(self) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._path.write_text(json.dumps(self._values, indent=2, sort_keys=True))


def fetch_current(
    client: BlizzardClient, connected_realm_ids: tuple[int, ...], state: LastModifiedState
) -> tuple[list[Snapshot], dict[str, str]]:
    """Fetch every source; return new snapshots and a per-source outcome (new / unchanged / failed: ...)."""
    snapshots: list[Snapshot] = []
    outcome: dict[str, str] = {}
    for source, path in source_paths(connected_realm_ids).items():
        try:
            response = client.get(path, namespace=f"dynamic-{client.region}", if_modified_since=state.get(source))
        except Exception as exc:  # one failing source must not block the others
            outcome[source] = f"failed: {type(exc).__name__}: {exc}"[:300]
            continue
        if response.not_modified or response.body is None:
            outcome[source] = "unchanged"
            continue
        # The snapshot time is when Blizzard built the snapshot (Last-Modified), not when we fetched it; the
        # same snapshot fetched twice therefore gets the same id.
        snapshot_ts = token_snapshot_ts(response.body) if source == TOKEN else response.last_modified
        if snapshot_ts is None:
            outcome[source] = "failed: response without Last-Modified"
            continue
        # Different API nodes can still serve the previous snapshot for a few minutes after a refresh.
        previous = state.get(source)
        if previous is not None and snapshot_ts <= previous:
            outcome[source] = "unchanged"
            continue
        snapshots.append(
            Snapshot(
                source=source,
                source_system=LIVE,
                snapshot_ts=snapshot_ts,
                fetched_at=response.fetched_at,
                body=response.body,
                origin=response.url,
            )
        )
        outcome[source] = "new"
    return snapshots, outcome


def commit_state(state: LastModifiedState, snapshots: list[Snapshot]) -> None:
    """Advance the conditional-request state only after the snapshots were written to landing."""
    for snapshot in snapshots:
        state.set(snapshot.source, snapshot.snapshot_ts)
    state.save()
