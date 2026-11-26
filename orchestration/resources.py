"""Dagster resources."""

import dagster as dg

from ingestion.blizzard import BlizzardClient


class BlizzardApiResource(dg.ConfigurableResource):
    client_id: str
    client_secret: str
    region: str = "eu"
    requests_per_second: float = 20.0

    def client(self) -> BlizzardClient:
        return BlizzardClient(self.client_id, self.client_secret, self.region, self.requests_per_second)
