-- One row per collected connected realm, with its member realm names and dominant locale.
select
    connected_realm_id,
    (array_agg(realm_name order by realm_id))[1] as primary_realm_name,
    string_agg(realm_name, ', ' order by realm_name) as realm_names,
    mode() within group (order by locale) as locale,
    mode() within group (order by timezone) as timezone,
    max(population) as population,
    max(status) as status,
    count(*) as member_realm_count,
    max(fetched_at) as fetched_at
from {{ source('raw', 'connected_realms') }}
group by connected_realm_id
