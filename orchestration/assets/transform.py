"""dbt models, seeds and tests as Dagster assets (dagster-dbt). Sources map to the raw assets via `meta.dagster`."""

import subprocess
from collections.abc import Mapping
from typing import Any

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from ingestion.settings import PROJECT_ROOT, get_settings
from quality.mart_checks import validate_marts

DBT_DIR = PROJECT_ROOT / "dbt"
DBT_PROJECT = DbtProject(project_dir=DBT_DIR, profiles_dir=DBT_DIR)


def _ensure_manifest() -> None:
    """Parse the dbt project when the code location loads, so the manifest always matches the models."""
    get_settings()  # loads .env on the host so the profile's env vars resolve
    subprocess.run(
        ["dbt", "parse", "--quiet", "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR)],
        check=True,
        cwd=DBT_DIR,
    )


_ensure_manifest()


class LayerTranslator(DagsterDbtTranslator):
    """Groups dbt nodes by their folder (staging, intermediate, marts, ...), so the asset graph shows the layers."""

    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> str | None:
        fqn = dbt_resource_props.get("fqn", [])
        if dbt_resource_props.get("resource_type") == "seed":
            return "seeds"
        return fqn[1] if len(fqn) > 2 else "dbt"


@dbt_assets(manifest=DBT_PROJECT.manifest_path, dagster_dbt_translator=LayerTranslator(), name="dbt_models")
def dbt_models(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    # `build` runs seeds, the snapshot, models and their tests in dependency order; a failing test stops the
    # models downstream of it, and every test shows up in Dagster as an asset check.
    yield from dbt.cli(["build"], context=context).stream()


MART_QUALITY_KEY = dg.AssetKey(["ops", "mart_quality"])


@dg.asset(
    key=MART_QUALITY_KEY,
    group_name="ops",
    deps=[dbt_models],
    kinds={"python"},
    description="GX check #2 on the freshly built marts: completeness, sales distribution, gold value, arbitrage.",
    check_specs=[
        dg.AssetCheckSpec(
            "gx_mart_quality",
            asset=MART_QUALITY_KEY,
            blocking=True,
            description="Completeness per source and hour, sales distribution shift, gold value, arbitrage share.",
        )
    ],
)
def mart_quality():
    outcome = validate_marts(get_settings().pg_url("reporter"))
    yield dg.MaterializeResult(metadata={"observed": dg.MetadataValue.json(outcome.observed)})
    yield dg.AssetCheckResult(
        passed=outcome.success,
        severity=dg.AssetCheckSeverity.ERROR,
        metadata={"failures": dg.MetadataValue.json(outcome.failures)},
    )
