-- Connected realms collected for the realm (non-commodity) markets.
select
    connected_realm_id as realm_key,
    connected_realm_id,
    coalesce(l.realm_label, c.primary_realm_name) as realm_name,
    realm_names as member_realms,
    member_realm_count,
    locale,
    case left(locale, 2)
        when 'en' then 'English'
        when 'de' then 'German'
        when 'fr' then 'French'
        when 'es' then 'Spanish'
        else locale
    end as language,
    timezone,
    initcap(lower(population)) as population,
    'EU' as region
from {{ ref('stg_blizzard__connected_realms') }} c
left join {{ ref('realm_labels') }} l using (connected_realm_id)
