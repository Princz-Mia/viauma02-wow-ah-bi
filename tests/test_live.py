from datetime import UTC, datetime, timedelta

from ingestion.blizzard import ApiResponse
from ingestion.live import LastModifiedState, commit_state, fetch_current

LM = datetime(2026, 11, 26, 19, 23, tzinfo=UTC)


class FakeClient:
    region = "eu"

    def __init__(self, token_body: bytes):
        self.token_body = token_body

    def get(self, path, namespace, if_modified_since=None, params=None):
        now = datetime.now(UTC)
        if path.endswith("/1080/auctions"):
            raise ConnectionError("boom")
        if if_modified_since is not None and if_modified_since >= LM:
            return ApiResponse(304, None, if_modified_since, now, path)
        body = self.token_body if "token" in path else b'{"auctions": []}'
        return ApiResponse(200, body, LM, now, path)


def test_fetch_current_reports_new_unchanged_and_failed(tmp_path, token_body):
    state = LastModifiedState(tmp_path / "state.json")
    client = FakeClient(token_body)
    snapshots, outcome = fetch_current(client, (1305, 1080), state)
    assert outcome["connected-realm-1305"] == "new"
    assert outcome["commodities"] == "new"
    assert outcome["token"] == "new"
    assert outcome["connected-realm-1080"].startswith("failed")
    assert {s.source for s in snapshots} == {"commodities", "token", "connected-realm-1305"}

    commit_state(state, snapshots)
    again, outcome = fetch_current(client, (1305,), LastModifiedState(tmp_path / "state.json"))
    assert again == []
    assert outcome["connected-realm-1305"] == "unchanged"


def test_state_is_not_advanced_before_commit(tmp_path, token_body):
    state = LastModifiedState(tmp_path / "state.json")
    fetch_current(FakeClient(token_body), (1305,), state)
    assert not (tmp_path / "state.json").exists()
    assert state.get("connected-realm-1305") is None
    state.set("connected-realm-1305", LM - timedelta(hours=1))
    assert state.get("connected-realm-1305") == LM - timedelta(hours=1)
