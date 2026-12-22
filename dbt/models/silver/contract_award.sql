{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['generated_internal_id'],
    schema='silver',
    on_schema_change='append_new_columns',
    tags=['silver']
) }}

{#
    Silver: USAspending contract awards, grain is one row per
    ``generated_internal_id`` (latest observed version). ``award_id`` is kept
    as a business attribute but is not the primary key because it is not
    standardized/unique across observations. Lineage columns stay in Bronze
    only. ``award_type`` is intentionally absent: the USAspending award search
    response used by the connector does not return an award-type field.
    NAICS/PSC are broken into atomic code + description fields.
#}

with src as (
    select
        award_id,
        payload_hash,
        payload_json,
        observed_at,
        run_id,
        ingest_date
    from {{ source('bronze', 'usaspending_award_observation') }}
),

parsed as (
    select
        get_json_object(payload_json, '$.generated_internal_id') as generated_internal_id,
        coalesce(award_id, get_json_object(payload_json, '$["Award ID"]')) as award_id,
        {{ normalize_award_id("coalesce(award_id, get_json_object(payload_json, '$[\"Award ID\"]'))") }} as normalized_award_id,
        get_json_object(payload_json, '$.internal_id') as internal_id,
        get_json_object(payload_json, '$["Recipient Name"]') as recipient_name,
        regexp_replace(
            regexp_replace(
                regexp_replace(upper(trim(get_json_object(payload_json, '$["Recipient Name"]'))),
                    ',\\s*(INCORPORATED|CORPORATION|COMPANY|INC|LLC|CORP|LTD|LLP|LP|CO|PC)\\.?\\s*$',
                    ' $1'),
                '\\.+$', ''
            ),
            '\\s+', ' '
        ) as recipient_name_clean,
        regexp_replace(
            regexp_replace(upper(trim(get_json_object(payload_json, '$["Recipient Name"]'))),
                '\\b(INCORPORATED|CORPORATION|COMPANY|INC|LLC|CORP|LTD|LLP|LP|CO|PC)\\b\\.?',
                ' '),
            '[^A-Z0-9 ]', ''
        ) as recipient_name_key_raw,
        upper(get_json_object(payload_json, '$["Recipient UEI"]')) as recipient_uei,
        get_json_object(payload_json, '$["Awarding Agency"]') as awarding_agency,
        get_json_object(payload_json, '$["Awarding Sub Agency"]') as awarding_sub_agency,
        get_json_object(payload_json, '$["Funding Agency"]') as funding_agency,
        get_json_object(payload_json, '$.agency_slug') as agency_slug,
        get_json_object(payload_json, '$.awarding_agency_id') as awarding_agency_id,
        sha2(upper(trim(regexp_replace(
            get_json_object(payload_json, '$["Awarding Agency"]'),
            '[[:space:]]+',
            ' '
        ))), 256) as agency_key,
        try_to_date(get_json_object(payload_json, '$["Start Date"]')) as start_date,
        try_to_date(get_json_object(payload_json, '$["End Date"]')) as end_date,
        try_cast(get_json_object(payload_json, '$["Award Amount"]') as decimal(18, 2)) as award_amount,
        try_to_timestamp(get_json_object(payload_json, '$["Last Modified Date"]')) as last_modified_at,
        nullif(regexp_replace(
            get_json_object(payload_json, '$.NAICS.code'),
            '[^0-9]',
            ''
        ), '') as naics_code,
        get_json_object(payload_json, '$.NAICS.description') as naics_description,
        get_json_object(payload_json, '$.PSC.code') as psc_code,
        regexp_replace(
            get_json_object(payload_json, '$.PSC.description'),
            '\\s*-\\s*', ' - '
        ) as psc_code_description,
        observed_at,
        payload_hash,
        run_id,
        ingest_date
    from src
),

derived as (
    select
        *,
        trim(regexp_replace(recipient_name_key_raw, '\\s+', ' ')) as recipient_name_key,
        case
            when psc_code_description is null then null
            when instr(psc_code_description, ' - ') > 0
                then trim(split(psc_code_description, ' - ')[0])
            else trim(psc_code_description)
        end as psc_category
    from parsed
),

ranked as (
    select
        *,
        row_number() over (
            partition by generated_internal_id
            order by last_modified_at desc nulls last, observed_at desc, payload_hash desc
        ) as _rn
    from derived
    where generated_internal_id is not null
      and trim(generated_internal_id) <> ''
)

select
    generated_internal_id,
    award_id,
    normalized_award_id,
    internal_id,
    recipient_name,
    recipient_name_clean,
    recipient_name_key,
    recipient_uei,
    awarding_agency,
    awarding_sub_agency,
    funding_agency,
    agency_slug,
    awarding_agency_id,
    agency_key,
    start_date,
    end_date,
    award_amount,
    last_modified_at,
    naics_code,
    naics_description,
    psc_code,
    psc_code_description,
    psc_category
from ranked
where _rn = 1
