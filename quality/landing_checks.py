"""GX check #1: blocking validation of landed snapshots before they reach the raw layer.

Expectations per landing table (schema, non-null keys, value ranges, uniqueness of the grain) plus two batch
rules on the snapshot registry: row count between 20 % and three times the source's recent median (catches
truncated or empty snapshots) and fetch delay (freshness).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime

import great_expectations as gx
import great_expectations.expectations as gxe
import pandas as pd
import pyarrow as pa

TIME_LEFT = ["SHORT", "MEDIUM", "LONG", "VERY_LONG"]
# Real markets move a lot: Tarren Mill grew from 51,000 to 238,000 listings between 2 and 9 December 2026 and fell
# back to 93,000 overnight on 10 December (a flood of bot listings, then its removal). The band therefore only
# rejects what no market does in an hour: a nearly empty snapshot (below 20 %) or an absurd inflation. Duplicated
# rows are caught by the uniqueness expectation.
ROW_COUNT_RATIO = (0.2, 3.0)
MAX_FETCH_DELAY_MINUTES = 180
# Token price plausibility in copper: 10,000 to 10,000,000 gold.
TOKEN_PRICE_RANGE = (10_000 * 10_000, 10_000_000 * 10_000)


def suites(connected_realm_ids: tuple[int, ...]) -> dict[str, list[gxe.Expectation]]:
    return {
        "realm_auctions": [
            *(
                gxe.ExpectColumnValuesToNotBeNull(column=c)
                for c in (
                    "snapshot_id",
                    "snapshot_ts",
                    "connected_realm_id",
                    "auction_id",
                    "item_id",
                    "quantity",
                )
            ),
            gxe.ExpectColumnValuesToBeInSet(column="connected_realm_id", value_set=list(connected_realm_ids)),
            gxe.ExpectColumnValuesToBeBetween(column="quantity", min_value=1),
            gxe.ExpectColumnValuesToBeBetween(column="buyout", min_value=1),
            gxe.ExpectColumnValuesToBeBetween(column="bid", min_value=1),
            gxe.ExpectColumnValuesToBeInSet(column="time_left", value_set=TIME_LEFT),
            gxe.ExpectCompoundColumnsToBeUnique(column_list=["snapshot_id", "auction_id"]),
        ],
        "commodity_auctions": [
            *(
                gxe.ExpectColumnValuesToNotBeNull(column=c)
                for c in ("snapshot_id", "snapshot_ts", "auction_id", "item_id", "quantity", "unit_price")
            ),
            gxe.ExpectColumnValuesToBeBetween(column="quantity", min_value=1),
            gxe.ExpectColumnValuesToBeBetween(column="unit_price", min_value=1),
            gxe.ExpectColumnValuesToBeInSet(column="time_left", value_set=TIME_LEFT),
            gxe.ExpectCompoundColumnsToBeUnique(column_list=["snapshot_id", "auction_id"]),
        ],
        "token_price": [
            gxe.ExpectColumnValuesToNotBeNull(column="price"),
            gxe.ExpectColumnValuesToBeBetween(
                column="price", min_value=TOKEN_PRICE_RANGE[0], max_value=TOKEN_PRICE_RANGE[1]
            ),
        ],
        "snapshots": [
            gxe.ExpectColumnValuesToBeUnique(column="snapshot_id"),
            gxe.ExpectColumnValuesToBeBetween(column="row_count", min_value=1),
            gxe.ExpectColumnValuesToBeBetween(
                column="row_count_ratio", min_value=ROW_COUNT_RATIO[0], max_value=ROW_COUNT_RATIO[1]
            ),
            gxe.ExpectColumnValuesToBeBetween(
                column="fetch_delay_minutes", min_value=0, max_value=MAX_FETCH_DELAY_MINUTES
            ),
        ],
    }


@dataclass
class HourValidation:
    hour: datetime
    success: bool
    failures: list[str] = field(default_factory=list)
    rows_checked: int = 0


class LandingValidator:
    """Runs the suites with an ephemeral GX context (one per Dagster run).

    Ephemeral: the suites are defined in code and nothing is written to a GX project folder; the results go to
    Dagster as asset check metadata instead.
    """

    def __init__(self, connected_realm_ids: tuple[int, ...]) -> None:
        self._context = gx.get_context(mode="ephemeral")
        self._datasource = self._context.data_sources.add_pandas(name="landing")
        self._batches = {}
        self._suites = {}
        for table, expectations in suites(connected_realm_ids).items():
            asset = self._datasource.add_dataframe_asset(name=table)
            self._batches[table] = asset.add_batch_definition_whole_dataframe(f"{table}_batch")
            suite = gx.ExpectationSuite(name=f"landing_{table}")
            for expectation in expectations:
                suite.add_expectation(expectation)
            self._suites[table] = self._context.suites.add(suite)

    def validate_hour(
        self, hour: datetime, tables: dict[str, pa.Table], reference_row_counts: dict[str, float]
    ) -> HourValidation:
        """`reference_row_counts`: recent median row count per source (missing source → ratio 1)."""
        result = HourValidation(hour=hour, success=True)
        for table, data in tables.items():
            # GX validates data frames through its pandas data source.
            frame = data.to_pandas()
            if table == "snapshots":
                frame = _with_batch_columns(frame, reference_row_counts)
            result.rows_checked += len(frame)
            batch = self._batches[table].get_batch(batch_parameters={"dataframe": frame})
            outcome = batch.validate(self._suites[table])
            for item in outcome.results:
                if not item.success:
                    result.success = False
                    config = item.expectation_config
                    unexpected = (item.result or {}).get("unexpected_count")
                    result.failures.append(
                        f"{table}: {config.type} {config.kwargs.get('column') or config.kwargs.get('column_list')}"
                        f" (unexpected={unexpected})"
                    )
        return result


def _with_batch_columns(frame: pd.DataFrame, reference_row_counts: dict[str, float]) -> pd.DataFrame:
    frame = frame.copy()
    reference = frame["source"].map(reference_row_counts).astype("float64")
    frame["row_count_ratio"] = (frame["row_count"] / reference).fillna(1.0)
    delay = (frame["fetched_at"] - frame["snapshot_ts"]).dt.total_seconds() / 60
    # The token index updates its timestamp rarely, so its delay is not a freshness signal.
    frame["fetch_delay_minutes"] = delay.where(frame["source"] != "token").fillna(0.0)
    return frame
