"""Publishes pipeline health to PostgreSQL (schema ops) for the Data Health report page:
recent Dagster runs and the latest result of every asset check (GX checks and dbt tests).
"""

from datetime import UTC, datetime

import dagster as dg
import psycopg2
from psycopg2.extras import execute_values

from ingestion.settings import get_settings
from orchestration.assets.transform import MART_QUALITY_KEY, dbt_models

DDL = """
CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
    run_id text PRIMARY KEY, job_name text, status text, partition text,
    start_time timestamptz, end_time timestamptz, duration_seconds numeric, published_at timestamptz
);
CREATE TABLE IF NOT EXISTS ops.quality_results (
    asset_key text, check_name text, tool text, passed boolean, severity text,
    evaluated_at timestamptz, run_id text, published_at timestamptz,
    PRIMARY KEY (asset_key, check_name)
);
"""


def _ts(value: float | None) -> datetime | None:
    return datetime.fromtimestamp(value, tz=UTC) if value else None


@dg.asset(
    key=dg.AssetKey(["ops", "pipeline_health"]),
    group_name="ops",
    # Runs after the dbt build and GX check #2, so their latest results are final.
    deps=[dbt_models, MART_QUALITY_KEY],
    kinds={"postgres"},
    description="Recent Dagster runs and the latest result of every GX check and dbt test, written to ops.",
)
def pipeline_health(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    instance = context.instance
    now = datetime.now(UTC)
    runs = []
    for record in instance.get_run_records(limit=500):
        run = record.dagster_run
        start, end = _ts(record.start_time), _ts(record.end_time)
        runs.append(
            (
                run.run_id,
                run.job_name,
                run.status.value,
                run.tags.get("dagster/partition")
                or (
                    f"{run.tags.get('dagster/asset_partition_range_start')}.."
                    f"{run.tags.get('dagster/asset_partition_range_end')}"
                    if run.tags.get("dagster/asset_partition_range_start")
                    else None
                ),
                start,
                end,
                (end - start).total_seconds() if start and end else None,
                now,
            )
        )
    checks = []
    for check_key in context.repository_def.asset_graph.asset_check_keys:
        record = instance.event_log_storage.get_latest_asset_check_execution_by_key([check_key]).get(check_key)
        evaluation = record.evaluation if record else None
        if evaluation is None or not hasattr(evaluation, "passed"):
            continue  # never executed, or only planned (still running)
        checks.append(
            (
                check_key.asset_key.to_user_string(),
                check_key.name,
                "Great Expectations" if check_key.name.startswith("gx_") else "dbt test",
                evaluation.passed,
                evaluation.severity.value,
                _ts(record.create_timestamp),
                record.run_id,
                now,
            )
        )
    conn = psycopg2.connect(get_settings().pg_url("loader"))
    try:
        with conn.cursor() as cur:
            cur.execute(DDL)
            execute_values(
                cur,
                "INSERT INTO ops.pipeline_runs VALUES %s ON CONFLICT (run_id) DO UPDATE SET status = EXCLUDED.status, "
                "end_time = EXCLUDED.end_time, duration_seconds = EXCLUDED.duration_seconds, "
                "published_at = EXCLUDED.published_at",
                runs,
            )
            if checks:
                cur.execute("TRUNCATE ops.quality_results")
                execute_values(cur, "INSERT INTO ops.quality_results VALUES %s", checks)
        conn.commit()
    finally:
        conn.close()
    failed = sum(1 for check in checks if not check[3])
    return dg.MaterializeResult(metadata={"runs": len(runs), "checks": len(checks), "checks_failed": failed})
