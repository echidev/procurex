{{--
model: mart_supplier_360
description: Gold mart for supplier 360 view.
depends: [silver.supplier_identity]
materialized: table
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
    from {{ ref('stg_supplier_identity') }}
)
select
    supplier_key,
    uei,
    supplier_name,
    resolution_status,
    count(*) as transaction_count,
    sum(transaction_amount) as net_transaction_action_total,
    count(distinct award_id) as distinct_awards,
    min(action_date) as first_action_date,
    max(action_date) as last_action_date
from {{ ref('stg_supplier_identity') }} as sup
join {{ ref('stg_supplier_identity') }} as tx
on sup.supplier_key = tx.supplier_key
group by supplier_key, uei, supplier_name, resolution_status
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
-- model: mart_supplier_360
-- Depends on: silver supplier_identity
-- Materialization: table (full refresh or incremental with ingest_date filter)
-- Materialization: incremental strategy with unique_key; aggregates transaction data per supplier.
-- Materialization: append or delete+insert strategy based on incremental flag.
PY