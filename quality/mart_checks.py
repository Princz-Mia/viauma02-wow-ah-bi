"""GX check #2: validation of the marts after each dbt build (completeness and distribution checks).

Each rule is evaluated by Great Expectations on a small frame produced by a SQL query against the marts:

  completeness   every collected source has a snapshot for each of the last 24 complete hours
  distribution   each realm's estimated daily units sold within ±70 % of its trailing 7-day median
                 (±60 % raised false alarms on the low-population realm, ~270 units/day)
  gold value     the latest HUF per 1,000 gold is present and plausible (1–100 HUF)
  arbitrage      the share of opportunities passing the filters stays below 50 % (a sudden jump signals
                 broken sale-price inputs)
"""

from dataclasses import dataclass, field

import great_expectations as gx
import great_expectations.expectations as gxe
import pandas as pd
import psycopg2

QUERIES = {
    "coverage_24h": """
        select source, count(*) filter (where coverage_status = 'missing') as missing_hours
        from ops.ops_snapshot_coverage
        where snapshot_hour >= date_trunc('hour', now()) - interval '25 hours'
          and snapshot_hour < date_trunc('hour', now()) - interval '1 hour'
        group by source
    """,
    "sales_shift": """
        with daily as (
            select realm_key, sales_date, sum(est_units_sold) as units
            from marts.fact_item_daily_sales
            where sales_date >= current_date - 9 and sales_date < current_date
            group by 1, 2
        ), latest as (
            select distinct on (realm_key) realm_key, sales_date, units
            from daily order by realm_key, sales_date desc
        )
        select l.realm_key, l.units / nullif(percentile_cont(0.5) within group (order by d.units), 0) as ratio
        from latest l
        join daily d on d.realm_key = l.realm_key and d.sales_date < l.sales_date and d.sales_date >= l.sales_date - 7
        group by l.realm_key, l.units
    """,
    "gold_value": """
        select huf_per_1000_gold from analytics.fact_gold_value_daily
        where calendar_date = (select max(calendar_date) from analytics.fact_gold_value_daily)
    """,
    "arbitrage_share": """
        select avg(case when passes_filters then 1.0 else 0.0 end) as passing_share
        from analytics.fact_arbitrage_opportunity
        where as_of_date = (select max(as_of_date) from analytics.fact_arbitrage_opportunity)
    """,
}

EXPECTATIONS = {
    "coverage_24h": [gxe.ExpectColumnValuesToBeBetween(column="missing_hours", min_value=0, max_value=0)],
    "sales_shift": [gxe.ExpectColumnValuesToBeBetween(column="ratio", min_value=0.3, max_value=1.7)],
    "gold_value": [
        gxe.ExpectTableRowCountToEqual(value=1),
        gxe.ExpectColumnValuesToBeBetween(column="huf_per_1000_gold", min_value=1, max_value=100),
    ],
    "arbitrage_share": [gxe.ExpectColumnValuesToBeBetween(column="passing_share", min_value=0, max_value=0.5)],
}


@dataclass
class MartValidation:
    success: bool = True
    failures: list[str] = field(default_factory=list)
    observed: dict[str, list[dict]] = field(default_factory=dict)


def validate_marts(pg_url: str) -> MartValidation:
    context = gx.get_context(mode="ephemeral")
    datasource = context.data_sources.add_pandas(name="marts")
    result = MartValidation()
    conn = psycopg2.connect(pg_url)
    try:
        for name, query in QUERIES.items():
            frame = pd.read_sql_query(query, conn)
            result.observed[name] = frame.head(20).to_dict("records")
            batch = datasource.add_dataframe_asset(name=name).add_batch_definition_whole_dataframe(name)
            suite = context.suites.add(gx.ExpectationSuite(name=f"marts_{name}"))
            for expectation in EXPECTATIONS[name]:
                suite.add_expectation(expectation)
            outcome = batch.get_batch(batch_parameters={"dataframe": frame}).validate(suite)
            for item in outcome.results:
                if not item.success:
                    result.success = False
                    result.failures.append(f"{name}: {item.expectation_config.type}")
    finally:
        conn.close()
    return result
