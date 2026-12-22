{{ config(
    materialized='table',
    schema='gold',
    on_schema_change='append_new_columns',
    tags=['gold']
) }}

{#
    Gold fact: USAspending transaction event, one row per transaction_fingerprint.

    transaction_amount is the source transaction action amount, not an award
    total or outlay. Supplier and agency attributes are resolved through
    dim_supplier/dim_agency using formal keys.
#}

select
    transaction_fingerprint,
    generated_internal_id,
    normalized_award_id as award_id,
    modification_number,
    action_date,
    transaction_amount,
    supplier_key,
    agency_key,
    naics_code,
    coalesce(naics_description_clean, trim(regexp_replace(naics_description, '\\s+', ' '))) as naics_description,
    psc_code,
    coalesce(psc_code_description_clean, trim(regexp_replace(psc_code_description, '\\s+', ' '))) as psc_description
from {{ ref('contract_transaction') }}
where award_id is not null
