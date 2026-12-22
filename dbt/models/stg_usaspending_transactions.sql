{{--
model: stg_usaspending_transactions
description: Parsed USAspending transaction observations.
depends: [bronze.usaspending_transaction_observation]
materialized: incremental
unique_key: transaction_fingerprint
--}}
with parsed as (
    select
        transaction_fingerprint,
        generated_internal_id,
        internal_id,
        award_id,
        modification_number,
        action_date,
        transaction_amount,
        recipient_name,
        recipient_uei,
        awarding_agency,
        naics_code,
        psc_code,
        row_fingerprint,
        payload_hash,
        ingest_date,
        source,
        object_uri
    from {{ ref('bronze_usaspending_transaction_observation') }}
)
select *
from parsed
where award_id is not null
and transaction_fingerprint is not null
{% if is_incremental() %}
where ingest_date > (select max(ingest_date) from {{ this }})
{% endif %}
{% if is_incremental() %}
{{ apply_insert_strategy(
    incremental_strategy='delete+insert',
    unique_key='transaction_fingerprint'
) %}
{% endif %}
-- dbt generates its own final select; keep model clean
--
-- model: stg_usaspending_transactions
-- Depends on: bronze.usaspending_transaction_observation
-- Materialization: incremental (delete+insert)
-- Unique key: transaction_fingerprint
-- Tests: not_null on award_id, transaction_fingerprint
-- Materialization: delete+insert; unique_key deduplicates fingerprints ingested in prior runs.
PY