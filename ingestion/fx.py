"""FX source (S5): ECB reference rates from the Frankfurter API, loaded with dlt (merge on date + currency)."""

from __future__ import annotations

from collections.abc import Iterator

import dlt
from dlt.sources.helpers import requests

FRANKFURTER_URL = "https://api.frankfurter.dev/v1"


def fx_rows(payload: dict) -> Iterator[dict]:
    """Flatten a Frankfurter time-series response into one row per day and quote currency."""
    base = payload["base"]
    for day, rates in sorted(payload.get("rates", {}).items()):
        for quote, rate in sorted(rates.items()):
            yield {"rate_date": day, "base_currency": base, "quote_currency": quote, "rate": rate}


@dlt.source(name="frankfurter")
def frankfurter_source(start_date: str, end_date: str, base: str = "EUR", symbols: tuple[str, ...] = ("HUF", "USD")):
    @dlt.resource(
        name="fx_rates",
        write_disposition="merge",
        primary_key=("rate_date", "base_currency", "quote_currency"),
        columns={"rate_date": {"data_type": "date"}, "rate": {"data_type": "double"}},
    )
    def fx_rates() -> Iterator[dict]:
        # ECB publishes on TARGET business days only; weekends and holidays have no rows.
        response = requests.get(
            f"{FRANKFURTER_URL}/{start_date}..{end_date}",
            params={"base": base, "symbols": ",".join(symbols)},
            timeout=60,
        )
        response.raise_for_status()
        yield from fx_rows(response.json())

    return fx_rates
