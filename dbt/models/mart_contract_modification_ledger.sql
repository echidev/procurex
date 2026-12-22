{{--
model: mart_contract_modification_ledger
description: Gold ledger for contract modification chronology.
depends: [silver.contract_transaction]
materialized: table
--}}
with parsed as (
    select
        award_id,
        transaction_fingerprint,
        modification_number,
        action_date,
        transaction_amount,
        recipient_name,
        recipient_uei,
        source,
        source_run_id
    from {{ ref('silver.contract_transaction') }}
)
select
    award_id,
    modification_number,
    action_date,
    transaction_amount,
    recipient_name,
    recipient_uei,
    source,
    source_run_id
from parsed
{% if is_incremental() %}
where ingest_date > (select max(ingest_date) from {{ this }})
{% endif %}
{% if is_incremental() %}
{{ apply_insert_strategy(
    incremental_strategy='delete+insert',
    unique_key='modification_number, action_date'
) %}
{% endif %}
--
-- model: mart_contract_modification_ledger
-- Depends on: silver contract_transaction
-- Materialization: table (delete+insert incremental)
-- Materialization: delete+insert ensures clean ledger per run; unique_key ensures no duplicate modification records.
PY