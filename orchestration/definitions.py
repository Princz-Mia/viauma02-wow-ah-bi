"""Dagster code location for the WoW Auction House BI pipeline."""

from datetime import UTC, datetime, timedelta

import dagster as dg
from dagster_dbt import DbtCliResource
from dagster_dlt import DagsterDltResource

from ingestion.archive import available_hours
from ingestion.settings import get_settings
from orchestration.assets.ingestion import (
    ARCHIVE_KEY,
    LIVE_KEY,
    RAW_KEYS,
    archive_snapshots,
    fx_rates,
    live_snapshots,
    raw_snapshots,
)
from orchestration.assets.maintenance import raw_retention
from orchestration.assets.ops_reporting import pipeline_health
from orchestration.assets.static import blizzard_static
from orchestration.assets.transform import DBT_PROJECT, dbt_models, mart_quality
from orchestration.partitions import SNAPSHOT_HOURS, hour_partition_key
from orchestration.resources import BlizzardApiResource
from orchestration.stuck_runs import stuck_run_sensor

# Runs that write landing/raw snapshot tables never overlap (tag concurrency limit in dagster.yaml).
SNAPSHOT_WRITES = {"wow/writes": "snapshots"}

live_ingest_job = dg.define_asset_job(
    "live_ingest",
    selection=dg.AssetSelection.assets(LIVE_KEY, *RAW_KEYS),
    partitions_def=SNAPSHOT_HOURS,
    # The current hour can be fetched only now, so live runs jump the queue ahead of archive batches.
    tags={**SNAPSHOT_WRITES, "dagster/priority": "10"},
    description="Fetch the current snapshots from the Blizzard API, validate, load to raw.",
)

archive_ingest_job = dg.define_asset_job(
    "archive_ingest",
    selection=dg.AssetSelection.assets(ARCHIVE_KEY, *RAW_KEYS),
    partitions_def=SNAPSHOT_HOURS,
    # Archive files are fixed: a retry would only repeat a failed check.
    tags={**SNAPSHOT_WRITES, "dagster/max_retries": "0"},
    description="Land archive-drop snapshots of the selected hours, validate, load to raw.",
)

fx_job = dg.define_asset_job("fx_ingest", selection=dg.AssetSelection.assets(fx_rates))

static_job = dg.define_asset_job(
    "static_ingest",
    selection=dg.AssetSelection.assets(blizzard_static),
    description="Realms, item classes and items seen on the auction house (incremental).",
)

transform_job = dg.define_asset_job(
    "transform",
    selection=dg.AssetSelection.assets(dbt_models, mart_quality, pipeline_health),
    # No automatic retries: a failed data-quality check does not change by re-running the same build.
    tags={"wow/writes": "dbt", "dagster/max_retries": "0"},
    description="dbt build (seeds, snapshot, models, tests), then publish pipeline health to ops.",
)

maintenance_job = dg.define_asset_job(
    "maintenance",
    selection=dg.AssetSelection.assets(raw_retention),
    tags=SNAPSHOT_WRITES,
    description="Raw retention (30 days) and table upkeep.",
)

maintenance_daily_schedule = dg.ScheduleDefinition(
    job=maintenance_job,
    cron_schedule="30 3 * * *",
    execution_timezone="UTC",
    default_status=dg.DefaultScheduleStatus.RUNNING,
)

static_hourly_schedule = dg.ScheduleDefinition(
    job=static_job,
    cron_schedule="5 * * * *",
    execution_timezone="UTC",
    default_status=dg.DefaultScheduleStatus.RUNNING,
    description="New item ids appear constantly; each run fetches at most 6,000 items.",
)

transform_hourly_schedule = dg.ScheduleDefinition(
    job=transform_job,
    cron_schedule="15 * * * *",
    execution_timezone="UTC",
    default_status=dg.DefaultScheduleStatus.RUNNING,
)


@dg.schedule(
    cron_schedule="35,55 * * * *",
    job=live_ingest_job,
    execution_timezone="UTC",
    default_status=dg.DefaultScheduleStatus.RUNNING,
    description="Blizzard refreshes snapshots at about hh:23; :55 retries cheaply (conditional request).",
)
def live_hourly_schedule(context: dg.ScheduleEvaluationContext):
    tick = context.scheduled_execution_time.astimezone(UTC)
    key = hour_partition_key(tick.replace(minute=0, second=0, microsecond=0))
    # The run key makes each tick unique: the daemon never launches the same tick twice (e.g. after a restart).
    return dg.RunRequest(run_key=f"{key}@{tick:%M}", partition_key=key)


fx_daily_schedule = dg.build_schedule_from_partitioned_job(
    fx_job, hour_of_day=17, minute_of_hour=0, default_status=dg.DefaultScheduleStatus.RUNNING
)


@dg.sensor(
    job=archive_ingest_job,
    minimum_interval_seconds=300,
    default_status=dg.DefaultSensorStatus.RUNNING,
    description="Launches archive_ingest for hours that appear in the archive drop folder, 24 hours per run.",
)
def archive_drop_sensor(context: dg.SensorEvaluationContext):
    in_flight = context.instance.get_run_records(
        dg.RunsFilter(
            job_name=archive_ingest_job.name,
            statuses=[dg.DagsterRunStatus.QUEUED, dg.DagsterRunStatus.STARTING, dg.DagsterRunStatus.STARTED],
        ),
        limit=1,
    )
    if in_flight:
        yield dg.SkipReason("archive runs still queued or running")
        return
    settings = get_settings()
    # pull_archive.py holds this lock while it moves files in; reading then could land half an hour folder.
    if (settings.archive_drop_dir / "_pull.lock").exists():
        yield dg.SkipReason("an archive pull is copying files into the drop folder")
        return
    # The newest hour may still be written by the collector; it is picked up on a later tick.
    cutoff = datetime.now(UTC) - timedelta(hours=1)
    valid = set(SNAPSHOT_HOURS.get_partition_keys())
    done = context.instance.get_materialized_partitions(ARCHIVE_KEY)
    pending = sorted(
        key
        for hour in available_hours(settings.archive_drop_dir, settings.region)
        if hour < cutoff and (key := hour_partition_key(hour)) in valid and key not in done
    )
    if not pending:
        yield dg.SkipReason("no new hours in the archive drop")
        return
    # Contiguous runs of at most 24 hours, each launched as one partition-range run.
    batches, batch = [], [pending[0]]
    for key in pending[1:]:
        previous = datetime.strptime(batch[-1], "%Y-%m-%d-%H:%M")
        if datetime.strptime(key, "%Y-%m-%d-%H:%M") - previous == timedelta(hours=1) and len(batch) < 24:
            batch.append(key)
        else:
            batches.append(batch)
            batch = [key]
    batches.append(batch)
    for batch in batches:
        yield dg.RunRequest(
            run_key=f"archive:{batch[0]}..{batch[-1]}",
            tags={
                "dagster/asset_partition_range_start": batch[0],
                "dagster/asset_partition_range_end": batch[-1],
            },
        )


defs = dg.Definitions(
    assets=[
        archive_snapshots,
        live_snapshots,
        raw_snapshots,
        fx_rates,
        blizzard_static,
        dbt_models,
        mart_quality,
        raw_retention,
        pipeline_health,
    ],
    jobs=[live_ingest_job, archive_ingest_job, fx_job, static_job, transform_job, maintenance_job],
    schedules=[
        live_hourly_schedule,
        fx_daily_schedule,
        static_hourly_schedule,
        transform_hourly_schedule,
        maintenance_daily_schedule,
    ],
    sensors=[archive_drop_sensor, stuck_run_sensor],
    resources={
        "blizzard": BlizzardApiResource(
            client_id=dg.EnvVar("BLIZZARD_CLIENT_ID"),
            client_secret=dg.EnvVar("BLIZZARD_CLIENT_SECRET"),
        ),
        "dlt": DagsterDltResource(),
        "dbt": DbtCliResource(project_dir=DBT_PROJECT),
    },
)
