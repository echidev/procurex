{{--
model: fact_contract_transaction
description: Gold fact table for contract transactions.
depends: [silver.contract_transaction]
materialized: table
--}}
select
    transaction_fingerprint,
    generated_internal_id,
    internal_id,
    award_id,
    modification_number,
    action_date,
    transaction_amount,
    'USAspending transaction action amount; not award total/outlay' as transaction_amount_semantics,
    recipient_name,
    recipient_uei,
    awarding_agency,
    awarding_sub_agency,
    funding_agency,
    naics_code,
    psc_code,
    source,
    source_run_id,
    ingest_date,
    object_uri,
    payload_hash
from {{ ref('stg_usaspending_transactions') }}
where award_id is not null

-- model: fact_contract_transaction
-- Depends on: silver contract_transaction
-- Materialization: table (full refresh)
-- Tests: not_null on transaction_fingerprint; unique on transaction_fingerprint
-- Materialization: full refresh ensures clean ledger snapshot.
PY