from datetime import UTC, datetime
from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"
HOUR_10 = datetime(2026, 11, 25, 10, tzinfo=UTC)
HOUR_11 = datetime(2026, 11, 25, 11, tzinfo=UTC)
SOURCES = {"commodities", "connected-realm-1305", "connected-realm-1080"}
REALMS = (1305, 1080)


@pytest.fixture
def drop_dir() -> Path:
    return FIXTURES / "archive_drop"


@pytest.fixture
def token_body() -> bytes:
    return (FIXTURES / "token_index.json").read_bytes()
