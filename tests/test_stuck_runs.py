import dagster as dg
from dagster._core.storage.dagster_run import DagsterRun

from orchestration import stuck_runs


def _add_started_run(instance: dg.DagsterInstance, run_id: str) -> None:
    instance.add_run(DagsterRun(job_name="transform", run_id=run_id, status=dg.DagsterRunStatus.STARTED))


def test_silent_run_is_marked_failed_and_active_run_is_kept(monkeypatch):
    with dg.instance_for_test() as instance:
        _add_started_run(instance, "stuck-run")
        _add_started_run(instance, "busy-run")
        ages = {"stuck-run": 3 * 3600, "busy-run": 120}
        monkeypatch.setattr(stuck_runs, "_last_event_age_seconds", lambda _instance, run_id, _start: ages[run_id])

        list(stuck_runs.stuck_run_sensor(dg.build_sensor_context(instance=instance)))

        assert instance.get_run_by_id("stuck-run").status == dg.DagsterRunStatus.FAILURE
        assert instance.get_run_by_id("busy-run").status == dg.DagsterRunStatus.STARTED
