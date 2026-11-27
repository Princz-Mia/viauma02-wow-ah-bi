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
    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> str | None:
        fqn = dbt_resource_props.get("fqn", [])
        if dbt_resource_props.get("resource_type") == "seed":
            return "seeds"
        return fqn[1] if len(fqn) > 2 else "dbt"


@dbt_assets(manifest=DBT_PROJECT.manifest_path, dagster_dbt_translator=LayerTranslator(), name="dbt_models")
def dbt_models(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


@dg.asset_check(
    asset=dg.AssetKey(["fact_item_daily_sales"]),
    name="gx_mart_quality",
    blocking=True,
    additional_deps=[
        dg.AssetKey(["ops_snapshot_coverage"]),
        dg.AssetKey(["fact_gold_value_daily"]),
        dg.AssetKey(["fact_arbitrage_opportunity"]),
    ],
    description="GX check #2: completeness per source and hour, sales distribution shift, gold value, arbitrage.",
)
def gx_mart_quality() -> dg.AssetCheckResult:
    outcome = validate_marts(get_settings().pg_url("reporter"))
    return dg.AssetCheckResult(
        passed=outcome.success,
        severity=dg.AssetCheckSeverity.ERROR,
        metadata={
            "failures": dg.MetadataValue.json(outcome.failures),
            "observed": dg.MetadataValue.json(outcome.observed),
        },
    )
