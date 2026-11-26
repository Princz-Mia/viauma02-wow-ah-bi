from ingestion.fx import fx_rows


def test_fx_rows_flatten_time_series():
    payload = {
        "base": "EUR",
        "rates": {"2025-11-27": {"USD": 1.1586, "HUF": 381.68}, "2025-11-26": {"HUF": 382.0, "USD": 1.1577}},
    }
    rows = list(fx_rows(payload))
    assert rows[0] == {"rate_date": "2025-11-26", "base_currency": "EUR", "quote_currency": "HUF", "rate": 382.0}
    assert len(rows) == 4
