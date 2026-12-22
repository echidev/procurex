{{--
model: stg_supplier_identity
description: Parsed supplier identity from transactions and awards.
depends: [bronze.usaspending_transaction_observation, bronze.usaspending_award_observation]
materialized: incremental
unique_key: supplier_key
--}}
with parsed as (
    select
        supplier_key,
        uei,
        supplier_name,
        resolution_status,
        name_aliases,
        source_systems,
        last_source_run_id
    from {{ ref('bronze.supplier_identity') }}
)
select *
from parsed
where supplier_key is not null
{% if is_incremental() %}
where ingest_date > (select max(ingest_date) from {{ this }})
{% endif %}
{% if is_incremental() %}
{{ apply_insert_strategy(
    incremental_strategy='delete+insert',
    unique_key='supplier_key'
) %}
{% endif %}
--
-- model: stg_supplier_identity
-- Depends on: bronze supplier identity tables
-- Materialization: incremental (delete+insert)
-- Unique key: supplier_key
-- Materialization: delete+insert ensures clean supplier identity records.
PY