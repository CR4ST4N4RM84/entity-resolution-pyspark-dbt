# Entity Resolution: PySpark + dbt

A small, self-contained rebuild of a cross-source entity-matching / deduplication
pipeline, extended onto a distributed-processing stack (PySpark) with tested,
documented transformation models (dbt). **Fully local and free to run** — no
cluster, no cloud warehouse, no API keys: PySpark runs in local mode, dbt targets
a local DuckDB file.

## The problem

Two upstream systems (a CRM export and a billing export) hold records for the
same real-world customers, but with no shared key and inconsistent formatting:
different name orderings ("Smith, James" vs "James Smith"), abbreviated street
types ("St" vs "Street"), inconsistent casing, and a partial (not full) overlap
between the two sources. The goal is a single trusted, deduplicated entity table
that downstream analytics can query with confidence.

## Architecture

```
data/raw/                         <- synthetic messy source data (generated, not real PII)
  source_a_crm.csv
  source_b_billing.csv
        |
        v
pyspark_job/entity_resolution.py  <- normalization, blocking, fuzzy matching,
        |                            connected-components resolution
        v
data/processed/resolved_entities/ <- one row per raw record + resolved_entity_id
        |
        v
dbt_project/models/staging/       <- stg_resolved_entities: light typing/renaming
        |
        v
dbt_project/models/marts/         <- dim_entities: one row per resolved entity,
                                      canonical name/address, source counts
```

## Design decisions worth discussing in an interview

- **Blocking before fuzzy matching.** Comparing every record to every other
  record is O(n²) and doesn't scale. Records are first grouped into "blocks"
  (sorted name initials + city) and fuzzy matching only runs within a block —
  the same practical shortcut used in production record-linkage systems.
- **Connected components on the driver, not in Spark SQL.** The match-pairs
  graph is small by construction (blocking keeps it small), so resolving
  merged groups is done with a plain Python union-find after collecting the
  candidate pairs — not with iterative Spark joins. An earlier version of this
  pipeline used iterative DataFrame joins to propagate labels and it silently
  built up unbounded query lineage across rounds, stalling the job. Recognizing
  when *not* to force something into distributed SQL is part of doing this
  correctly.
- **dbt sits downstream of the "hard" matching logic.** dbt is a transformation
  and testing/documentation layer, not a fuzzy-matching engine — pushing the
  matching algorithm into dbt/SQL would be the wrong tool for that job. PySpark
  does the algorithmic work; dbt owns correctness testing and documentation of
  the resulting table.
- **The custom dbt test (`assert_reasonable_dedup_rate`) matters more than the
  generic ones.** `unique`/`not_null` catch schema problems. They don't catch
  a matching threshold that's silently wrong — e.g. too strict (almost nothing
  merges) or too loose (everything collapses into one entity). The custom
  singular test checks that the *shape* of the dedup result is plausible,
  which is the class of bug generic tests can't see.

## Running it

```bash
pip install -r requirements.txt

# 1. Generate synthetic messy source data
python3 generate_synthetic_data.py

# 2. Run the PySpark matching job (local mode, no cluster)
python3 pyspark_job/entity_resolution.py

# 3. Run dbt models + tests (local DuckDB, no warehouse)
cd dbt_project
DBT_PROFILES_DIR=. dbt run  --vars '{"resolved_entities_path": "../data/processed/resolved_entities"}'
DBT_PROFILES_DIR=. dbt test --vars '{"resolved_entities_path": "../data/processed/resolved_entities"}'
DBT_PROFILES_DIR=. dbt docs generate --vars '{"resolved_entities_path": "../data/processed/resolved_entities"}'
DBT_PROFILES_DIR=. dbt docs serve  # browse the generated documentation site
```

## Results on the synthetic dataset

- 985 raw records ingested from two sources
- 606 resolved unique entities
- 11/11 dbt tests passing, including the custom dedup-rate sanity check

## Suggested CV bullet

> Rebuilt an entity-resolution pipeline using PySpark for distributed,
> blocked fuzzy matching and dbt for tested, documented transformation
> models — extending prior first-principles deduplication work onto a
> modern lakehouse-style stack.
