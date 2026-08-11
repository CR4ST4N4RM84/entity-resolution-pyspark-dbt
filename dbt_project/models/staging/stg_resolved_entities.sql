-- Staging layer: reads the PySpark job's output directly (DuckDB can query
-- CSV/Parquet in place, no load step needed). Light renaming/typing only —
-- no business logic here, that belongs downstream in marts.

select
    source_id,
    source_system,
    name_norm,
    address_norm,
    city_norm,
    resolved_entity_id
from read_csv_auto('{{ var("resolved_entities_path") }}/*.csv', header=true)
