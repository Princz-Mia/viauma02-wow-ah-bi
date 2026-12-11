"""Static game data (S4): connected realms, item classes/subclasses and items (incremental), loaded with dlt.

Items are fetched only for ids seen in the auction snapshots that are missing from raw.items or older than the
refresh age, capped per run so the API rate limit is respected.
"""

import json
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime

import dlt
import psycopg2
import requests

from ingestion.blizzard import BlizzardClient


def _now() -> datetime:
    return datetime.now(UTC)


def realm_rows(connected_realm_id: int, payload: dict, fetched_at: datetime) -> Iterator[dict]:
    for realm in payload.get("realms", []):
        yield {
            "connected_realm_id": connected_realm_id,
            "realm_id": realm["id"],
            "realm_name": realm.get("name"),
            "realm_slug": realm.get("slug"),
            "locale": realm.get("locale"),
            "timezone": realm.get("timezone"),
            "realm_type": (realm.get("type") or {}).get("type"),
            "population": (payload.get("population") or {}).get("type"),
            "status": (payload.get("status") or {}).get("type"),
            "has_queue": payload.get("has_queue"),
            "fetched_at": fetched_at,
        }


def item_row(item_id: int, item: dict | None, media: dict | None, fetched_at: datetime) -> dict:
    """Flatten an item (and its media) response; a missing item is kept as a row so it is not retried hourly."""
    if item is None:
        return {"item_id": item_id, "found": False, "fetched_at": fetched_at}
    preview = item.get("preview_item") or {}
    icon = next((a.get("value") for a in (media or {}).get("assets", []) if a.get("key") == "icon"), None)
    return {
        "item_id": item_id,
        "found": True,
        "name": item.get("name"),
        "quality": (item.get("quality") or {}).get("type"),
        "item_level": item.get("level"),
        "required_level": item.get("required_level"),
        "item_class_id": (item.get("item_class") or {}).get("id"),
        "item_class_name": (item.get("item_class") or {}).get("name"),
        "item_subclass_id": (item.get("item_subclass") or {}).get("id"),
        "item_subclass_name": (item.get("item_subclass") or {}).get("name"),
        "inventory_type": (item.get("inventory_type") or {}).get("type"),
        "binding": (preview.get("binding") or {}).get("type"),
        "purchase_price": item.get("purchase_price"),
        "sell_price": item.get("sell_price"),
        "max_count": item.get("max_count"),
        "is_equippable": item.get("is_equippable"),
        "is_stackable": item.get("is_stackable"),
        "icon_url": icon,
        "fetched_at": fetched_at,
    }


def _get_json(client: BlizzardClient, path: str, namespace: str, attempts: int = 3) -> dict | None:
    """GET a JSON document; None for 404. Connections dropped mid-body are retried (urllib3 retries only
    failures before the response headers)."""
    for attempt in range(1, attempts + 1):
        try:
            response = client.get(path, namespace)
        except requests.HTTPError as exc:
            if exc.response is not None and exc.response.status_code == 404:
                return None
            raise
        except (requests.ConnectionError, requests.exceptions.ChunkedEncodingError):
            if attempt == attempts:
                raise
            time.sleep(2 * attempt)
            continue
        return None if response.body is None else json.loads(response.body)
    return None


def items_to_fetch(pg_url: str, lookback_days: int, refresh_days: int, limit: int) -> list[int]:
    """Item ids seen in recent snapshots that are not in raw.items yet, or whose row is older than refresh_days."""
    conn = psycopg2.connect(pg_url)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('raw.items') IS NOT NULL")
            has_items = cur.fetchone()[0]
            known = (
                "SELECT item_id FROM raw.items WHERE fetched_at >= now() - make_interval(days => %(refresh)s)"
                if has_items
                else "SELECT NULL::integer WHERE false"
            )
            # Incremental lookup: only ids seen on the auction house lately and not fetched (recently) yet.
            cur.execute(
                f"""
                SELECT item_id FROM (
                    SELECT DISTINCT item_id FROM raw.realm_auctions
                    WHERE snapshot_ts >= now() - make_interval(days => %(lookback)s)
                    UNION
                    SELECT DISTINCT item_id FROM raw.commodity_auctions
                    WHERE snapshot_ts >= now() - make_interval(days => %(lookback)s)
                ) seen
                EXCEPT {known}
                ORDER BY 1
                LIMIT %(limit)s
                """,
                {"lookback": lookback_days, "refresh": refresh_days, "limit": limit},
            )
            return [row[0] for row in cur.fetchall()]
    finally:
        conn.close()


@dlt.source(name="blizzard_static")
def blizzard_static_source(
    client: BlizzardClient | None,
    connected_realm_ids: tuple[int, ...] = (),
    item_ids: tuple[int, ...] = (),
    workers: int = 8,
):
    @dlt.resource(name="connected_realms", write_disposition="merge", primary_key=("connected_realm_id", "realm_id"))
    def connected_realms() -> Iterator[dict]:
        for realm_id in connected_realm_ids:
            payload = _get_json(client, f"/data/wow/connected-realm/{realm_id}", f"dynamic-{client.region}")
            if payload:
                yield from realm_rows(realm_id, payload, _now())

    @dlt.resource(name="item_subclasses", write_disposition="merge", primary_key=("item_class_id", "item_subclass_id"))
    def item_subclasses() -> Iterator[dict]:
        namespace = f"static-{client.region}"
        index = _get_json(client, "/data/wow/item-class/index", namespace) or {}
        fetched_at = _now()
        for item_class in index.get("item_classes", []):
            detail = _get_json(client, f"/data/wow/item-class/{item_class['id']}", namespace) or {}
            for subclass in detail.get("item_subclasses", []):
                yield {
                    "item_class_id": item_class["id"],
                    "item_class_name": item_class.get("name"),
                    "item_subclass_id": subclass["id"],
                    "item_subclass_name": subclass.get("name"),
                    "fetched_at": fetched_at,
                }

    @dlt.resource(name="items", write_disposition="merge", primary_key="item_id")
    def items() -> Iterator[list[dict]]:
        namespace = f"static-{client.region}"

        def fetch(item_id: int) -> dict | None:
            try:
                item = _get_json(client, f"/data/wow/item/{item_id}", namespace)
                media = _get_json(client, f"/data/wow/media/item/{item_id}", namespace) if item else None
            except requests.RequestException:
                return None  # not recorded, so the next run tries this item again
            return item_row(item_id, item, media, _now())

        # Requests are I/O-bound; eight threads share the client's throttle, so the rate limit still holds.
        with ThreadPoolExecutor(max_workers=workers) as pool:
            batch = []
            for row in pool.map(fetch, item_ids):
                if row is None:
                    continue
                batch.append(row)
                if len(batch) >= 500:
                    yield batch
                    batch = []
            if batch:
                yield batch

    return connected_realms, item_subclasses, items
