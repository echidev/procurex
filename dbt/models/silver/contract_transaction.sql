{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['transaction_fingerprint'],
    schema='silver',
    on_schema_change='append_new_columns',
    tags=['silver']
) }}

{#
    Silver: USAspending contract transactions, grain is one row per
    ``transaction_fingerprint`` (deterministic hash of stable business fields).
    Lineage columns (``payload_hash``, ``source_run_id``, ``ingest_date``,
    ``source``, ``object_uri``) stay in Bronze only.  NAICS and PSC are broken
    into atomic code + description fields from the payload JSON dicts.
#}

with src as (
    select
        award_id,
        generated_internal_id,
        modification_number,
        action_date,
        transaction_amount,
        row_fingerprint,
        payload_hash,
        payload_json,
        run_id,
        ingest_date
    from {{ source('bronze', 'usaspending_transaction_observation') }}
),

parsed as (
    select
        coalesce(
            generated_internal_id,
            get_json_object(payload_json, '$.generated_internal_id')
        ) as generated_internal_id,
        get_json_object(payload_json, '$.internal_id') as internal_id,
        coalesce(award_id, get_json_object(payload_json, '$["Award ID"]')) as award_id,
        coalesce(modification_number, get_json_object(payload_json, '$["Mod"]')) as modification_number,
        try_cast(
            coalesce(
                get_json_object(payload_json, '$["Action Date"]'),
                action_date
            ) as date
        ) as action_date,
        try_cast(transaction_amount as decimal(18, 2)) as transaction_amount,
        get_json_object(payload_json, '$["Recipient Name"]') as recipient_name,
        upper(trim(get_json_object(payload_json, '$["Recipient UEI"]'))) as recipient_uei,
        get_json_object(payload_json, '$["Awarding Agency"]') as awarding_agency,
        get_json_object(payload_json, '$["Awarding Sub Agency"]') as awarding_sub_agency,
        get_json_object(payload_json, '$["Funding Agency"]') as funding_agency,
        nullif(regexp_replace(
            get_json_object(payload_json, '$.NAICS.code'),
            '[^0-9]',
            ''
        ), '') as naics_code,
        get_json_object(payload_json, '$.NAICS.description') as naics_description,
        nullif(upper(trim(get_json_object(payload_json, '$.PSC.code'))), '') as psc_code,
        get_json_object(payload_json, '$.PSC.description') as psc_code_description,
        trim(regexp_replace(get_json_object(payload_json, '$.NAICS.description'), '\\s+', ' ')) as naics_description_clean,
        trim(regexp_replace(get_json_object(payload_json, '$.PSC.description'), '\\s+', ' ')) as psc_code_description_clean,
        sha2(upper(trim(regexp_replace(
            get_json_object(payload_json, '$["Awarding Agency"]'),
            '[[:space:]]+',
            ' '
        ))), 256) as agency_key,
        {{ top_tier_agency_key('get_json_object(payload_json, \'$["Awarding Agency"]\')') }} as top_tier_agency_key,
        {{ normalize_award_id('coalesce(award_id, get_json_object(payload_json, \'$["Award ID"]\'))') }} as normalized_award_id,
        case
            when coalesce(trim(get_json_object(payload_json, '$["Recipient UEI"]')), '') <> ''
              or coalesce(trim(get_json_object(payload_json, '$["Recipient Name"]')), '') <> ''
                then {{ supplier_key(
                    'upper(get_json_object(payload_json, \'$["Recipient UEI"]\'))',
                    'get_json_object(payload_json, \'$["Recipient Name"]\')'
                ) }}
            else null
        end as supplier_key,
        row_fingerprint as transaction_fingerprint,
        run_id,
        ingest_date
    from src
),

ranked as (
    select
        *,
        row_number() over (
            partition by transaction_fingerprint
            order by ingest_date desc, run_id desc
        ) as _rn
    from parsed
    where award_id is not null
      and transaction_fingerprint is not null
)

select
    generated_internal_id,
    internal_id,
    award_id,
    modification_number,
    action_date,
    transaction_amount,
    recipient_name,
    recipient_uei,
    awarding_agency,
    awarding_sub_agency,
    funding_agency,
    naics_code,
    naics_description,
    naics_description_clean,
    psc_code,
    psc_code_description,
    psc_code_description_clean,
    agency_key,
    top_tier_agency_key,
    normalized_award_id,
    supplier_key,
    transaction_fingerprint
from ranked
where _rn = 1
