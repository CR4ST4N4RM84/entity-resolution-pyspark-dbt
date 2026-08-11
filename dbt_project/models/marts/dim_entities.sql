-- Mart layer: one row per resolved real-world entity.
-- Picks a canonical name/address (first non-null by source priority: CRM
-- treated as system-of-record) and reports how many source systems and raw
-- records fed into each resolved entity, which is the key trust signal for
-- downstream consumers of "is this dedup actually working".

with ranked as (
    select
        *,
        row_number() over (
            partition by resolved_entity_id
            order by case when source_system = 'crm' then 0 else 1 end, source_id
        ) as rn
    from {{ ref('stg_resolved_entities') }}
),

canonical as (
    select
        resolved_entity_id,
        name_norm as canonical_name,
        address_norm as canonical_address,
        city_norm as canonical_city
    from ranked
    where rn = 1
),

agg as (
    select
        resolved_entity_id,
        count(*) as raw_record_count,
        count(distinct source_system) as source_system_count,
        array_agg(distinct source_system) as source_systems
    from {{ ref('stg_resolved_entities') }}
    group by resolved_entity_id
)

select
    c.resolved_entity_id,
    c.canonical_name,
    c.canonical_address,
    c.canonical_city,
    a.raw_record_count,
    a.source_system_count,
    a.source_systems
from canonical c
join agg a using (resolved_entity_id)
