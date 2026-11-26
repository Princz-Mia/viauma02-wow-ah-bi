from datetime import UTC, datetime
from email.utils import format_datetime

from ingestion.blizzard import BlizzardClient

LM = datetime(2026, 11, 26, 19, 23, tzinfo=UTC)


class Response:
    def __init__(self, status, json_body=None, content=b"", headers=None):
        self.status_code = status
        self._json = json_body
        self.content = content
        self.headers = headers or {}

    def json(self):
        return self._json

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(self.status_code)


class Session:
    def __init__(self, gets):
        self.gets = list(gets)
        self.token_calls = 0
        self.headers_seen = []

    def post(self, url, **kwargs):
        self.token_calls += 1
        return Response(200, {"access_token": f"t{self.token_calls}", "expires_in": 86399})

    def get(self, url, headers=None, params=None, timeout=None):
        self.headers_seen.append(headers)
        return self.gets.pop(0)


def test_token_is_cached_and_last_modified_parsed():
    ok = Response(200, content=b"{}", headers={"Last-Modified": format_datetime(LM, usegmt=True)})
    session = Session([ok, ok])
    client = BlizzardClient("id", "secret", session=session, requests_per_second=1000)
    first = client.get("/data/wow/token/index", "dynamic-eu")
    client.get("/data/wow/token/index", "dynamic-eu")
    assert session.token_calls == 1
    assert first.last_modified == LM
    assert session.headers_seen[0]["Battlenet-Namespace"] == "dynamic-eu"


def test_not_modified_and_token_refresh_on_401():
    session = Session([Response(401), Response(304)])
    client = BlizzardClient("id", "secret", session=session, requests_per_second=1000)
    response = client.get("/x", "dynamic-eu", if_modified_since=LM)
    assert response.not_modified
    assert session.token_calls == 2
    assert session.headers_seen[1]["If-Modified-Since"] == "Thu, 26 Nov 2026 19:23:00 GMT"
