"""Print recent Dagster runs (status, job, partition or range) from the local webserver's GraphQL API."""

import json
import sys
import urllib.request
from collections import Counter

URL = "http://127.0.0.1:3001/graphql"
QUERY = "{ runsOrError(limit: %d) { ... on Runs { results { runId status jobName tags { key value } } } } }"


def main(limit: int = 40) -> None:
    request = urllib.request.Request(
        URL, data=json.dumps({"query": QUERY % limit}).encode(), headers={"Content-Type": "application/json"}
    )
    runs = json.load(urllib.request.urlopen(request))["data"]["runsOrError"]["results"]
    print(dict(Counter((run["jobName"], run["status"]) for run in runs)))
    for run in runs[:10]:
        tags = {tag["key"]: tag["value"] for tag in run["tags"]}
        part = tags.get("dagster/partition") or (
            f"{tags.get('dagster/asset_partition_range_start')}..{tags.get('dagster/asset_partition_range_end')}"
        )
        print(f"{run['status']:<10} {run['jobName']:<16} {part}  {run['runId'][:8]}")


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 40)
