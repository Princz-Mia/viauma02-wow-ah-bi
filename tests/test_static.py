from datetime import UTC, datetime

from ingestion.static import item_row, realm_rows

NOW = datetime(2026, 11, 26, 21, 0, tzinfo=UTC)


def test_realm_rows_flatten_member_realms():
    payload = {
        "id": 1084,
        "has_queue": False,
        "status": {"type": "UP"},
        "population": {"type": "FULL"},
        "realms": [
            {
                "id": 1084,
                "name": "Tarren Mill",
                "slug": "tarren-mill",
                "locale": "enGB",
                "timezone": "Europe/Paris",
                "type": {"type": "PVP"},
            },
            {
                "id": 1085,
                "name": "Dentarg",
                "slug": "dentarg",
                "locale": "enGB",
                "timezone": "Europe/Paris",
                "type": {"type": "PVP"},
            },
        ],
    }
    rows = list(realm_rows(1084, payload, NOW))
    assert [row["realm_name"] for row in rows] == ["Tarren Mill", "Dentarg"]
    assert all(row["population"] == "FULL" and row["connected_realm_id"] == 1084 for row in rows)


def test_item_row_flattens_item_and_icon():
    item = {
        "id": 224435,
        "name": "Pattern: Duskthread Lining",
        "quality": {"type": "EPIC"},
        "level": 1,
        "required_level": 1,
        "item_class": {"id": 9, "name": "Recipe"},
        "item_subclass": {"id": 2, "name": "Tailoring"},
        "inventory_type": {"type": "NON_EQUIP"},
        "purchase_price": 250000,
        "sell_price": 50000,
        "is_equippable": False,
        "is_stackable": False,
        "preview_item": {"binding": {"type": "ON_ACQUIRE"}},
    }
    media = {"assets": [{"key": "icon", "value": "https://render.worldofwarcraft.com/eu/icons/56/4549190.jpg"}]}
    row = item_row(224435, item, media, NOW)
    assert row["found"] is True
    assert row["item_class_name"] == "Recipe" and row["item_subclass_id"] == 2
    assert row["binding"] == "ON_ACQUIRE"
    assert row["icon_url"].endswith("4549190.jpg")


def test_missing_item_is_recorded_as_not_found():
    assert item_row(1, None, None, NOW) == {"item_id": 1, "found": False, "fetched_at": NOW}
