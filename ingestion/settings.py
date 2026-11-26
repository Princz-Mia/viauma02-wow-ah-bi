"""Runtime settings, read from environment variables (and `.env` when running on the host)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from urllib.parse import quote

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _load_dotenv(path: Path) -> None:
    """Set variables from a `.env` file without overriding the real environment."""
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip())


@dataclass(frozen=True)
class Settings:
    region: str
    connected_realm_ids: tuple[int, ...]
    blizzard_client_id: str
    blizzard_client_secret: str
    data_dir: Path
    pg_host: str
    pg_port: int
    pg_database: str

    @property
    def landing_dir(self) -> Path:
        return self.data_dir / "landing"

    @property
    def archive_drop_dir(self) -> Path:
        return self.data_dir / "archive_drop"

    @property
    def state_dir(self) -> Path:
        return self.data_dir / "state"

    @property
    def pipelines_dir(self) -> Path:
        """dlt working directory; in Docker a container-local volume (many small files, slow on bind mounts)."""
        return Path(os.environ.get("DLT_PIPELINES_DIR", self.state_dir / "dlt"))

    def pg_url(self, role: str) -> str:
        password = os.environ[f"{role.upper()}_PG_PASSWORD"]
        return f"postgresql://{role}:{quote(password)}@{self.pg_host}:{self.pg_port}/{self.pg_database}"


def load_realm_config(path: Path | None = None) -> tuple[str, tuple[int, ...]]:
    config = yaml.safe_load((path or PROJECT_ROOT / "config" / "realms.yml").read_text(encoding="utf-8"))
    return config["region"], tuple(int(realm["id"]) for realm in config["connected_realms"])


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    _load_dotenv(PROJECT_ROOT / ".env")
    region, realm_ids = load_realm_config()
    return Settings(
        region=region,
        connected_realm_ids=realm_ids,
        blizzard_client_id=os.environ.get("BLIZZARD_CLIENT_ID", ""),
        blizzard_client_secret=os.environ.get("BLIZZARD_CLIENT_SECRET", ""),
        data_dir=Path(os.environ.get("DATA_DIR", PROJECT_ROOT / "data")),
        pg_host=os.environ.get("PG_HOST", "127.0.0.1"),
        pg_port=int(os.environ.get("PG_PORT", os.environ.get("POSTGRES_HOST_PORT", "5436"))),
        pg_database=os.environ.get("PG_DATABASE", "wow_ah_bi"),
    )
