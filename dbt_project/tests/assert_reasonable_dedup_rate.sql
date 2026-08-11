-- Custom test: fails if the dedup rate looks implausible.
-- If the PySpark matching threshold is misconfigured (too strict -> almost
-- nothing merges, too loose -> everything merges into one blob), the
-- pipeline would still "succeed" with valid-looking data but silently wrong
-- results. This test catches that class of failure, which unique/not_null
-- tests alone cannot.
--
-- dbt convention: a singular test SELECTs rows that indicate failure.
-- Zero rows returned = test passes.

with stats as (
    select
        count(*) as total_entities,
        sum(case when raw_record_count > 1 then 1 else 0 end) as merged_entities
    from {{ ref('dim_entities') }}
)

select *
from stats
where
    -- expect at least some merging to have happened (sources genuinely overlap)
    merged_entities < 1
    -- expect not everything collapsed into a handful of giant entities
    or merged_entities > total_entities * 0.95
