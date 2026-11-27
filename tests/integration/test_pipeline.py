"""Integration test: archive files → landing Parquet → raw (dlt) → dbt build (all models and tests).

Runs against the Docker PostgreSQL in a throwaway database `wow_ah_bi_it`, on recorded snapshots: four
consecutive hours of two connected realms and the commodity market, trimmed to the same 35 auctions each
(tests/fixtures/integration_drop). Skipped when the database is not reachable.

    uv run pytest -m integration
"""

import dataclasses
import os
from datetime import UTC, datetime
from pathlib import Path

import psycopg2
import pytest

from ingestion import archive, landing, raw
from ingestion.settings import PROJECT_ROOT, get_settings
from ingestion.snapshots import ARCHIVE

pytestmark = pytest.mark.integration

FIXTURE_DROP = Path(__file__).resolve().parents[1] / "fixtures" / "integration_drop"
DATABASE = "wow_ah_bi_it"
HOURS = [datetime(2026, 11, 24, hour, tzinfo=UTC) for hour in (10, 11, 12, 13)]
SOURCES = {"commodities", "connected-realm-1305", "connected-realm-1080"}

STATIC_DDL = """
CREATE TABLE raw.connected_realms (connected_realm_id bigint, realm_id bigint, realm_name text, realm_slug text,
    locale text, timezone text, realm_type text, population text, status text, has_queue boolean,
    fetched_at timestamptz);
INSERT INTO raw.connected_realms VALUES
    (1305, 1305, 'Kazzak', 'kazzak', 'enGB', 'Europe/Paris', 'NORMAL', 'FULL', 'UP', false, now()),
    (1080, 1080, 'Khadgar', 'khadgar', 'enGB', 'Europe/Paris', 'NORMAL', 'LOW', 'UP', false, now());
CREATE TABLE raw.item_subclasses (item_class_id bigint, item_class_name text, item_subclass_id bigint,
    item_subclass_name text, fetched_at timestamptz);
INSERT INTO raw.item_subclasses VALUES (2, 'Weapon', 7, 'Sword', now());
CREATE TABLE raw.items (item_id bigint, found boolean, name text, quality text, item_level bigint,
    required_level bigint, item_class_id bigint, item_class_name text, item_subclass_id bigint,
    item_subclass_name text, inventory_type text, binding text, purchase_price bigint, sell_price bigint,
    max_count bigint, is_equippable boolean, is_stackable boolean, icon_url text, fetched_at timestamptz);
CREATE TABLE raw.fx_rates (rate_date date, base_currency text, quote_currency text, rate double precision);
INSERT INTO raw.fx_rates VALUES ('2026-11-23', 'EUR', 'HUF', 372.28), ('2026-11-23', 'EUR', 'USD', 1.0939),
    ('2026-11-24', 'EUR', 'HUF', 372.5), ('2026-11-24', 'EUR', 'USD', 1.095);
"""


def _superuser_url(settings) -> str:
    password = os.environ.get("POSTGRES_PASSWORD", "")
    return f"postgresql://postgres:{password}@{settings.pg_host}:{settings.pg_port}"


@pytest.fixture(scope="module")
def warehouse(tmp_path_factory):
    settings = get_settings()
    try:
        admin = psycopg2.connect(_superuser_url(settings) + "/postgres", connect_timeout=5)
    except psycopg2.OperationalError:
        pytest.skip("PostgreSQL (docker compose) is not reachable")
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute(f"DROP DATABASE IF EXISTS {DATABASE} WITH (FORCE)")
        cur.execute(f"CREATE DATABASE {DATABASE}")
    conn = psycopg2.connect(_superuser_url(settings) + f"/{DATABASE}")
    conn.autocommit = True
    template = (PROJECT_ROOT / "sql" / "init" / "warehouse-schemas.sql.tmpl").read_text(encoding="utf-8")
    with conn.cursor() as cur:
        cur.execute(template.replace("{database}", DATABASE))
    conn.close()
    data_dir = tmp_path_factory.mktemp("data")
    yield dataclasses.replace(settings, pg_database=DATABASE, data_dir=data_dir)
    with admin.cursor() as cur:
        cur.execute(f"DROP DATABASE IF EXISTS {DATABASE} WITH (FORCE)")
    admin.close()


def _query(settings, sql: str) -> list[tuple]:
    conn = psycopg2.connect(settings.pg_url("transformer"))
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchall()
    finally:
        conn.close()


def test_pipeline_end_to_end(warehouse, monkeypatch):
    settings = warehouse

    # 1. archive drop → landing Parquet
    registry = archive.load_registry(FIXTURE_DROP)
    files = archive.discover(FIXTURE_DROP, "eu", HOURS[0], HOURS[-1].replace(hour=14), SOURCES)
    snapshots = [archive.read_snapshot(f, registry) for f in files]
    assert len(snapshots) == 12
    landed = landing.write_snapshots(snapshots, settings.landing_dir, settings.pipelines_dir, ARCHIVE)
    assert landed.hours == HOURS

    # 2. landing → raw; loading again changes nothing
    first = raw.load_hours(HOURS, settings.landing_dir, settings.pg_url("loader"), settings.pipelines_dir)
    assert first.snapshots_loaded == 12
    again = raw.load_hours(HOURS, settings.landing_dir, settings.pg_url("loader"), settings.pipelines_dir)
    assert again.snapshots_loaded == 0 and again.snapshots_skipped == 12
    conn = psycopg2.connect(settings.pg_url("loader"))
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute(STATIC_DDL)
    conn.close()

    # 3. dbt build: seeds, item snapshot, all models and all data tests
    from dbt.cli.main import dbtRunner

    monkeypatch.setenv("PG_DATABASE", DATABASE)
    monkeypatch.setenv("PG_HOST", settings.pg_host)
    monkeypatch.setenv("PG_PORT", str(settings.pg_port))
    dbt_dir = PROJECT_ROOT / "dbt"
    result = dbtRunner().invoke(
        [
            "build",
            "--project-dir",
            str(dbt_dir),
            "--profiles-dir",
            str(dbt_dir),
            "--target-path",
            str(settings.data_dir / "dbt_target"),
            "--quiet",
        ]
    )
    failed = [r.node.name for r in (result.result or []) if r.status in ("error", "fail")]
    assert result.success, f"dbt build failed: {failed or result.exception}"

    # 4. the marts hold what the four snapshots imply
    outcomes = dict(_query(settings, "SELECT outcome, count(*) FROM intermediate.int_auction_lifecycle GROUP BY 1"))
    assert outcomes.get("open", 0) > 0
    assert sum(outcomes.get(o, 0) for o in ("likely_sold", "likely_expired", "likely_cancelled", "ambiguous")) > 0
    # auctions present in the last snapshot are open; every closed one vanished after its last sighting
    assert (
        _query(
            settings,
            """
        SELECT count(*) FROM intermediate.int_auction_lifecycle
        WHERE (outcome = 'open') <> (last_seen_ts = (
            SELECT max(s.snapshot_ts) FROM raw.snapshots s
            WHERE s.connected_realm_id = int_auction_lifecycle.connected_realm_id))
    """,
        )[0][0]
        == 0
    )
    assert _query(settings, "SELECT count(*) FROM marts.fact_listing_daily")[0][0] > 0
    assert _query(settings, "SELECT count(DISTINCT snapshot_hour) FROM marts.fact_commodity_hourly")[0][0] == 4
    assert _query(settings, "SELECT count(*) FROM marts.dim_realm")[0][0] == 2
