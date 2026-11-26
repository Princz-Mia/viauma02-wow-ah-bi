"""Partitions: snapshot hours (UTC) and FX days. Past hours are rebuilt from landing, never from the API."""

from datetime import UTC, datetime, timedelta

import dagster as dg

# First snapshot of the archive drop: 2026-11-07 20:21 UTC. end_offset=1 exposes the current hour for live runs.
SNAPSHOT_HOURS = dg.HourlyPartitionsDefinition(start_date="2026-11-07-20:00", timezone="UTC", end_offset=1)
FX_DAYS = dg.DailyPartitionsDefinition(start_date="2025-11-01", timezone="UTC", end_offset=1)

HOUR_KEY_FORMAT = "%Y-%m-%d-%H:%M"
# Ranges run as one run; the archive sensor splits work into 24-hour runs itself.
SNAPSHOT_BATCH = dg.BackfillPolicy.single_run()


def hour_partition_key(hour: datetime) -> str:
    return hour.astimezone(UTC).strftime(HOUR_KEY_FORMAT)


def partition_hours(context: dg.AssetExecutionContext) -> list[datetime]:
    window = context.partition_time_window
    hours, hour = [], window.start.astimezone(UTC)
    while hour < window.end:
        hours.append(hour)
        hour += timedelta(hours=1)
    return hours
