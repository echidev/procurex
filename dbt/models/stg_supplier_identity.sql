{#
model: stg_supplier_identity
description: Parsed supplier identity from transactions and awards.
depends: [bronze.usaspending_transaction_observation, bronze.usaspending_award_observation]
materialized: incremental
unique_key: supplier_key
#}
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
