"""Frees the run queue after the laptop slept or Docker restarted.

Runs execute inside the dagster-code container. If that process dies mid-run (sleep, reboot, restart), the run
stays STARTED forever and the tag concurrency limits keep every later run of the same group queued; the
default run launcher cannot detect this. A run whose last event is older than STUCK_AFTER is marked failed.
Healthy runs log an event at least every few minutes (each dbt model, each step), so an hour of silence means
the worker is gone.
"""

import time
from datetime import timedelta

import dagster as dg

STUCK_AFTER = timedelta(minutes=60)


def _last_event_age_seconds(instance: dg.DagsterInstance, run_id: str, started_at: float | None) -> float:
    connection = instance.get_records_for_run(run_id, limit=1, ascending=False)
    last = connection.records[0].timestamp if connection.records else started_at
    return time.time() - (last or time.time())


@dg.sensor(
    minimum_interval_seconds=600,
    default_status=dg.DefaultSensorStatus.RUNNING,
    description="Marks runs failed whose worker died (no event for 60 minutes), so queued runs can start.",
)
def stuck_run_sensor(context: dg.SensorEvaluationContext):
    instance = context.instance
    records = instance.get_run_records(
        dg.RunsFilter(statuses=[dg.DagsterRunStatus.STARTED, dg.DagsterRunStatus.STARTING])
    )
    failed = []
    for record in records:
        age = _last_event_age_seconds(instance, record.dagster_run.run_id, record.start_time)
        if age > STUCK_AFTER.total_seconds():
            instance.report_run_failed(
                record.dagster_run,
                message=f"No event for {age / 60:.0f} minutes: the run worker is gone (sleep or restart).",
            )
            failed.append(f"{record.dagster_run.job_name}:{record.dagster_run.run_id[:8]}")
    if failed:
        context.log.warning(f"marked stuck runs as failed: {', '.join(failed)}")
        yield dg.SkipReason(f"marked {len(failed)} stuck run(s) as failed: {', '.join(failed)}")
    else:
        yield dg.SkipReason(f"{len(records)} run(s) in progress, none stuck")
