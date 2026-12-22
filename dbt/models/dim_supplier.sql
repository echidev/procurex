{{--
model: dim_supplier
description: Gold dimension for suppliers.
depends: [silver.supplier_identity]
materialized: table
--}}
select
    supplier_key,
    uei,
    supplier_name,
    resolution_status,
    name_aliases,
    source_systems,
    last_source_run_id
from {{ ref('stg_supplier_identity') }}
where supplier_key is not null

-- model: dim_supplier
-- Depends on: silver supplier_identity
-- Materialization: table (full refresh)
-- Tests: not_null on supplier_key; unique on supplier_key
-- Materialization: full refresh ensures clean dimension snapshot.
PY