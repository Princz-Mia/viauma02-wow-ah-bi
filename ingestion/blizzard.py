"""Thin Battle.net Game Data API client: OAuth client-credentials token cache, retries, throttling."""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import format_datetime, parsedate_to_datetime

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

TOKEN_URL = "https://oauth.battle.net/token"


@dataclass(frozen=True)
class ApiResponse:
    status: int
    body: bytes | None
    last_modified: datetime | None
    fetched_at: datetime
    url: str

    @property
    def not_modified(self) -> bool:
        return self.status == 304


def _session() -> requests.Session:
    # 429 (rate limited) and 5xx are temporary on Blizzard's side: retry with 2, 4, 8, 16 s pauses, or as long
    # as the Retry-After header asks. Other 4xx errors are real errors and are raised at once.
    retry = Retry(
        total=4,
        backoff_factor=2,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET", "POST"}),
        respect_retry_after_header=True,
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


class BlizzardClient:
    def __init__(
        self,
        client_id: str,
        client_secret: str,
        region: str = "eu",
        requests_per_second: float = 20.0,
        session: requests.Session | None = None,
        timeout: float = 120.0,
    ) -> None:
        if not client_id or not client_secret:
            raise ValueError("BLIZZARD_CLIENT_ID and BLIZZARD_CLIENT_SECRET must be set")
        self._client_id = client_id
        self._client_secret = client_secret
        self.region = region
        self.base_url = f"https://{region}.api.blizzard.com"
        self._session = session or _session()
        self._timeout = timeout
        self._min_interval = 1.0 / requests_per_second
        self._last_request = 0.0
        self._lock = threading.Lock()
        self._token: str | None = None
        self._token_expires = 0.0

    def _access_token(self, force: bool = False) -> str:
        if force or self._token is None or time.monotonic() >= self._token_expires:
            response = self._session.post(
                TOKEN_URL,
                data={"grant_type": "client_credentials"},
                auth=(self._client_id, self._client_secret),
                timeout=30,
            )
            response.raise_for_status()
            payload = response.json()
            self._token = payload["access_token"]
            # Refresh five minutes before Blizzard expires the token.
            self._token_expires = time.monotonic() + max(int(payload.get("expires_in", 0)) - 300, 60)
        return self._token

    def _throttle(self) -> None:
        # Blizzard allows 100 requests/s and 36,000/hour per client. The hourly snapshot run needs only ten
        # requests; the limit matters for the static item lookups, which run in several threads (hence the lock).
        with self._lock:
            wait = self._last_request + self._min_interval - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            self._last_request = time.monotonic()

    def get(
        self,
        path: str,
        namespace: str,
        if_modified_since: datetime | None = None,
        params: dict[str, str] | None = None,
    ) -> ApiResponse:
        url = self.base_url + path
        # One locale keeps item names in a single language (otherwise every name comes in ~10 languages).
        query = {"locale": "en_GB", **(params or {})}
        for attempt in (1, 2):
            headers = {
                "Authorization": f"Bearer {self._access_token(force=attempt == 2)}",
                # dynamic-eu: data that changes (auctions, token, realms); static-eu: game data (items, classes)
                "Battlenet-Namespace": namespace,
            }
            if if_modified_since is not None:
                headers["If-Modified-Since"] = format_datetime(if_modified_since.astimezone(UTC), usegmt=True)
            self._throttle()
            response = self._session.get(url, headers=headers, params=query, timeout=self._timeout)
            if response.status_code == 401 and attempt == 1:
                continue  # expired or revoked token: fetch a new one once
            break
        fetched_at = datetime.now(UTC)
        # 304 Not Modified: the snapshot has not changed since If-Modified-Since, so there is no body to store.
        if response.status_code == 304:
            return ApiResponse(304, None, if_modified_since, fetched_at, url)
        response.raise_for_status()
        last_modified = response.headers.get("Last-Modified")
        return ApiResponse(
            status=response.status_code,
            body=response.content,
            last_modified=parsedate_to_datetime(last_modified).astimezone(UTC) if last_modified else None,
            fetched_at=fetched_at,
            url=url,
        )
