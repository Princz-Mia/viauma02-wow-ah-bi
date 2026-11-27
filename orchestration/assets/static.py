"""Static game data (S4) through dagster-dlt: connected realms, item classes and items seen on the auction house."""

import dagster as dg
import dlt
from dagster_dlt import DagsterDltResource, dlt_assets
from dlt.destinations import postgres

from ingestion.blizzard import BlizzardClient
from ingestion.settings import get_settings
from ingestion.static import blizzard_static_source, items_to_fetch
from orchestration.assets.ingestion import RawTranslator
from orchestration.resources import BlizzardApiResource


class StaticDataConfig(dg.Config):
    lookback_days: int = 2  # item ids seen in snapshots of the last N days (30 for a first, full run)
    refresh_days: int = 14  # re-fetch items older than this, so changes reach the SCD2 item dimension
    max_items: int = 6000  # ~2 calls per item at 40 req/s ≈ 5 minutes


def _static_pipeline() -> dlt.Pipeline:
    settings = get_settings()
    return dlt.pipeline(
        pipeline_name="blizzard_static",
        destination=postgres(credentials=settings.pg_url("loader")),
        dataset_name="raw",
        pipelines_dir=str(settings.pipelines_dir),
    )


@dlt_assets(
    dlt_source=blizzard_static_source(client=None),
    dlt_pipeline=_static_pipeline(),
    name="blizzard_static",
    dagster_dlt_translator=RawTranslator(),
)
def blizzard_static(
    context: dg.AssetExecutionContext, dlt: DagsterDltResource, blizzard: BlizzardApiResource, config: StaticDataConfig
):
    """Source S4: realms and item classes in full, items incrementally (new ids and stale rows only)."""
    settings = get_settings()
    item_ids = items_to_fetch(settings.pg_url("loader"), config.lookback_days, config.refresh_days, config.max_items)
    context.log.info(f"fetching {len(item_ids)} items")
    client = BlizzardClient(blizzard.client_id, blizzard.client_secret, blizzard.region, requests_per_second=40)
    source = blizzard_static_source(
        client=client, connected_realm_ids=settings.connected_realm_ids, item_ids=tuple(item_ids)
    )
    yield from dlt.run(context=context, dlt_source=source)
