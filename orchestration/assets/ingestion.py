"""Ingestion assets: archive drop and live API snapshots → landing Parquet (GX check #1) → raw; FX rates."""

import statistics
from collections import defaultdict
from datetime import UTC, datetime, timedelta

import dagster as dg
import dlt
import psycopg2
from dagster_dlt import DagsterDltResource, DagsterDltTranslator, dlt_assets
from dagster_dlt.translator import DltResourceTranslatorData
from dlt.destinations import postgres

from ingestion import archive, landing, live, raw
from ingestion.fx import frankfurter_source
from ingestion.settings import get_settings
from ingestion.snapshots import ARCHIVE, COMMODITIES, LIVE, realm_source
from orchestration.partitions import FX_DAYS, SNAPSHOT_BATCH, SNAPSHOT_HOURS, partition_hours
from orchestration.resources import BlizzardApiResource
from quality.landing_checks import LandingValidator

ARCHIVE_KEY = dg.AssetKey(["landing", "archive_snapshots"])
LIVE_KEY = dg.AssetKey(["landing", "live_snapshots"])
RAW_TABLES = ("realm_auctions", "commodity_auctions", "token_price", "snapshots")
RAW_KEYS = [dg.AssetKey(["raw", table]) for table in RAW_TABLES]
CHECK_TABLES = ("realm_auctions", "commodity_auctions", "token_price", "snapshots")
# Run tag for an operator who has inspected a failed row-count check and accepts the change as real (e.g. the
# Tarren Mill listings fell by 83 % at the 9 December 2026 maintenance): the batch is then compared with its own
# median instead of the history before it. Every other expectation still applies.
BATCH_BASELINE_TAG = ("wow/row_count_baseline", "batch")


def _reference_row_counts(before: datetime) -> dict[str, float]:
    """Median row count per source over the last 48 loaded snapshots before `before`.

    Two days of history: long enough to smooth out the daily rhythm of the market, short enough to follow a
    real trend (e.g. more listings after a patch). The median is not moved by a single broken snapshot.
    """
    settings = get_settings()
    try:
        conn = psycopg2.connect(settings.pg_url("loader"))
    except psycopg2.Error:
        return {}
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('raw.snapshots')")
            if cur.fetchone()[0] is None:
                return {}
            cur.execute(
                """
                SELECT source, percentile_cont(0.5) WITHIN GROUP (ORDER BY row_count)
                FROM (
                    SELECT source, row_count,
                           row_number() OVER (PARTITION BY source ORDER BY snapshot_ts DESC) AS rn
                    FROM raw.snapshots WHERE snapshot_ts < %s AND snapshot_ts >= %s
                ) recent
                WHERE rn <= 48
                GROUP BY source
                """,
                (before, before - timedelta(days=7)),
            )
            return {source: float(median) for source, median in cur.fetchall()}
    finally:
        conn.close()


def _validate(
    hours: list[datetime], source_system: str, extra_failures: list[str], batch_baseline: bool = False
) -> dg.AssetCheckResult:
    """Run GX check #1 over the landed hours of one source system."""
    settings = get_settings()
    validator = LandingValidator(settings.connected_realm_ids)
    reference = _reference_row_counts(min(hours)) if hours and not batch_baseline else {}
    failed_hours: dict[str, list[str]] = {}
    rows_checked = 0
    batch_counts: dict[str, list[int]] = defaultdict(list)
    landed: dict[datetime, dict] = {}
    for hour in hours:
        tables = {
            table: data
            for table in CHECK_TABLES
            if (data := landing.read_hour(settings.landing_dir, table, hour, source_system)) is not None
        }
        if tables:
            landed[hour] = tables
            for row in tables["snapshots"].select(["source", "row_count"]).to_pylist():
                batch_counts[row["source"]].append(row["row_count"])
    # Sources without history (first loads) are compared with the batch median.
    for source, counts in batch_counts.items():
        reference.setdefault(source, float(statistics.median(counts)))
    for hour, tables in landed.items():
        outcome = validator.validate_hour(hour, tables, reference)
        rows_checked += outcome.rows_checked
        if not outcome.success:
            failed_hours[f"{hour:%Y-%m-%d %H:00}"] = outcome.failures
    passed = not failed_hours and not extra_failures
    return dg.AssetCheckResult(
        passed=passed,
        severity=dg.AssetCheckSeverity.ERROR,
        metadata={
            "hours_validated": len(landed),
            "rows_checked": rows_checked,
            "failed_hours": dg.MetadataValue.json(failed_hours),
            "other_failures": dg.MetadataValue.json(extra_failures),
            "row_count_baseline": "batch (accepted by operator)" if batch_baseline else "history",
        },
    )


@dg.asset(
    key=ARCHIVE_KEY,
    group_name="ingestion",
    partitions_def=SNAPSHOT_HOURS,
    backfill_policy=SNAPSHOT_BATCH,
    kinds={"dlt", "parquet"},
    description=(
        "Source S8: raw Blizzard API responses from the archive drop (an earlier, external collection), "
        "flattened to landing Parquet with dlt. One partition per snapshot hour (UTC)."
    ),
    # blocking=True: if the check fails, the downstream raw assets of the same run are not executed, so a bad
    # batch never reaches the warehouse (the corrupted-batch demo shows this).
    check_specs=[
        dg.AssetCheckSpec(
            "gx_landing_quality",
            asset=ARCHIVE_KEY,
            blocking=True,
            description="GX check #1: schema, keys, ranges, grain uniqueness, row-count drift, freshness.",
        )
    ],
)
def archive_snapshots(context: dg.AssetExecutionContext):
    settings = get_settings()
    hours = partition_hours(context)
    sources = {COMMODITIES, *(realm_source(realm_id) for realm_id in settings.connected_realm_ids)}
    registry = archive.load_registry(settings.archive_drop_dir)
    failures: list[str] = []
    snapshots_total, rows = 0, defaultdict(int)
    for hour in hours:
        files = archive.discover(settings.archive_drop_dir, settings.region, hour, hour + timedelta(hours=1), sources)
        snapshots = []
        for archive_file in files:
            try:
                snapshots.append(archive.read_snapshot(archive_file, registry))
            except archive.ChecksumMismatch as exc:
                failures.append(str(exc))
        result = landing.write_snapshots(snapshots, settings.landing_dir, settings.pipelines_dir, source_system=ARCHIVE)
        snapshots_total += result.snapshots
        for table, count in result.rows.items():
            rows[table] += count
        if len(files) < len(sources):
            context.log.warning(f"{hour:%Y-%m-%d %H:00}: {len(files)} of {len(sources)} sources in the drop")
    yield dg.MaterializeResult(
        asset_key=ARCHIVE_KEY,
        metadata={
            "hours": len(hours),
            "snapshots": snapshots_total,
            **{f"rows_{k}": v for k, v in rows.items()},
        },
    )
    batch_baseline = context.run.tags.get(BATCH_BASELINE_TAG[0]) == BATCH_BASELINE_TAG[1]
    if batch_baseline:
        context.log.warning("row counts compared with this batch's own median (operator override)")
    yield _validate(hours, ARCHIVE, failures, batch_baseline)


@dg.asset(
    key=LIVE_KEY,
    group_name="ingestion",
    partitions_def=SNAPSHOT_HOURS,
    kinds={"dlt", "parquet"},
    description=(
        "Sources S1–S3: current connected-realm auctions, region commodities and WoW Token price from the "
        "Blizzard Game Data API (conditional requests), flattened to landing Parquet with dlt. Only the current "
        "hour can be fetched; past hours are rebuilt from landing."
    ),
    check_specs=[
        dg.AssetCheckSpec(
            "gx_landing_quality",
            asset=LIVE_KEY,
            blocking=True,
            description="GX check #1: schema, keys, ranges, grain uniqueness, row-count drift, freshness.",
        )
    ],
)
def live_snapshots(context: dg.AssetExecutionContext, blizzard: BlizzardApiResource):
    settings = get_settings()
    hour = partition_hours(context)[0]
    current_hour = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    if hour < current_hour - timedelta(hours=1):
        raise dg.Failure(
            f"The API serves only the current state; partition {hour:%Y-%m-%d %H:00} is in the past. "
            "Past hours come from the archive drop or are re-materialized from landing."
        )
    # The state file remembers the Last-Modified time of each source, for If-Modified-Since requests.
    state = live.LastModifiedState(settings.state_dir / "live_last_modified.json")
    snapshots, outcome = live.fetch_current(blizzard.client(), settings.connected_realm_ids, state)
    result = landing.write_snapshots(snapshots, settings.landing_dir, settings.pipelines_dir, source_system=LIVE)
    failed = {source: status for source, status in outcome.items() if status.startswith("failed")}
    if failed:
        context.log.warning(f"failed sources: {failed}")
    # One or two unreachable sources must not block the others; more than that fails the check.
    check = _validate(result.hours, LIVE, [f"{s}: {m}" for s, m in failed.items()] if len(failed) > 2 else [])
    if check.passed:
        live.commit_state(state, snapshots)
    else:
        # A rejected batch leaves no trace: removed from landing, and the state is not advanced, so a retry fetches
        # and checks the same snapshots again instead of passing on an empty batch.
        landing.discard_snapshots(snapshots, settings.landing_dir, settings.pipelines_dir, source_system=LIVE)
    yield dg.MaterializeResult(
        asset_key=LIVE_KEY,
        metadata={
            "new_snapshots": len(snapshots),
            "hours_written": ", ".join(f"{h:%Y-%m-%d %H:00}" for h in result.hours) or "none",
            "outcome": dg.MetadataValue.json(outcome),
            **{f"rows_{k}": v for k, v in result.rows.items()},
        },
    )
    yield check


@dg.multi_asset(
    specs=[
        dg.AssetSpec(
            key,
            deps=[ARCHIVE_KEY, LIVE_KEY],
            group_name="raw",
            kinds={"dlt", "postgres"},
            description=f"raw.{key.path[-1]}: typed snapshot rows loaded from landing by dlt (live wins over archive).",
        )
        for key in RAW_KEYS
    ],
    partitions_def=SNAPSHOT_HOURS,
    backfill_policy=SNAPSHOT_BATCH,
    name="raw_snapshots",
)
def raw_snapshots(context: dg.AssetExecutionContext):
    settings = get_settings()
    hours = partition_hours(context)
    if len(hours) == 1:
        # A live snapshot published late can belong to the previous hour; loading is incremental, so this is cheap.
        hours = [hours[0] - timedelta(hours=1), hours[0]]
    result = raw.load_hours(hours, settings.landing_dir, settings.pg_url("loader"), settings.pipelines_dir)
    context.log.info(
        f"loaded {result.snapshots_loaded} snapshots ({dict(result.by_system)}), skipped {result.snapshots_skipped}"
    )
    for key in RAW_KEYS:
        yield dg.MaterializeResult(
            asset_key=key,
            metadata={
                "rows_loaded": result.rows.get(key.path[-1], 0),
                "snapshots_loaded": result.snapshots_loaded,
                "snapshots_skipped": result.snapshots_skipped,
            },
        )


class RawTranslator(DagsterDltTranslator):
    def get_asset_spec(self, data: DltResourceTranslatorData) -> dg.AssetSpec:
        spec = super().get_asset_spec(data)
        return spec.replace_attributes(key=dg.AssetKey(["raw", data.resource.table_name]), group_name="raw")


def _fx_pipeline() -> dlt.Pipeline:
    settings = get_settings()
    return dlt.pipeline(
        pipeline_name="fx_rates",
        destination=postgres(credentials=settings.pg_url("loader")),
        dataset_name="raw",
        pipelines_dir=str(settings.pipelines_dir),
    )


@dlt_assets(
    dlt_source=frankfurter_source(start_date="2025-11-01", end_date="2025-11-01"),
    dlt_pipeline=_fx_pipeline(),
    name="fx_rates",
    partitions_def=FX_DAYS,
    backfill_policy=dg.BackfillPolicy.single_run(),
    dagster_dlt_translator=RawTranslator(),
)
def fx_rates(context: dg.AssetExecutionContext, dlt: DagsterDltResource):
    """Source S5: ECB reference rates EUR→HUF/USD (Frankfurter), merged by date and currency."""
    window = context.partition_time_window
    start, end = window.start.date(), (window.end - timedelta(days=1)).date()
    yield from dlt.run(context=context, dlt_source=frankfurter_source(start.isoformat(), end.isoformat()))
