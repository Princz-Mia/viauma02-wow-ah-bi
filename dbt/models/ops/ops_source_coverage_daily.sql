-- Daily coverage per source: share of hours captured live, via the archive, and missing (Data Health page).
select
    snapshot_hour::date as coverage_date,
    source,
    source_kind,
    connected_realm_id,
    count(*) as expected_hours,
    count(*) filter (where coverage_status = 'live') as live_hours,
    count(*) filter (where coverage_status = 'archive') as archive_hours,
    count(*) filter (where coverage_status = 'missing') as missing_hours,
    round(100.0 * count(*) filter (where coverage_status <> 'missing') / count(*), 1) as coverage_pct
from {{ ref('ops_snapshot_coverage') }}
group by 1, 2, 3, 4
