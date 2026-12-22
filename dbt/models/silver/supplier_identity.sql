{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['supplier_key'],
    schema='silver',
    on_schema_change='append_new_columns',
    tags=['silver']
) }}

{#
    Silver supplier identity, grain is one row per ``supplier_key`` (PK).

    Identity is UEI-first: a valid 12-character UEI becomes the key and is
    marked ``resolved_uei``. When UEI is absent, the key is a deterministic
    hash of the normalized name (``name:<sha256>``) and marked
    ``unresolved_name``. ``supplier_key`` is the only identifier column
    (no separate duplicated ``uei`` column). Name/source history lives in
    ``supplier_name_alias`` and ``supplier_source``.
#}

with tx as (
    select
        upper(trim(recipient_uei)) as uei_norm,
        trim(recipient_name) as supplier_name,
        'usaspending' as source_system
    from {{ ref('contract_transaction') }}
    where coalesce(trim(recipient_name), '') <> ''
       or coalesce(trim(recipient_uei), '') <> ''
),
aw as (
    select
        upper(trim(recipient_uei)) as uei_norm,
        trim(recipient_name) as supplier_name,
        'usaspending' as source_system
    from {{ ref('contract_award') }}
    where coalesce(trim(recipient_name), '') <> ''
       or coalesce(trim(recipient_uei), '') <> ''
),
sam as (
    select
        cast(null as string) as uei_norm,
        trim(awardee_name) as supplier_name,
        'sam_gov' as source_system
    from {{ ref('opportunity_snapshot') }}
    where coalesce(trim(awardee_name), '') <> ''
),
combined as (
    select * from tx
    union all
    select * from aw
    union all
    select * from sam
),
keyed as (
    select
        case
            when uei_norm rlike '^[A-Z0-9]{12}$' then concat('uei:', uei_norm)
            else concat('name:', sha2(upper(trim(coalesce(supplier_name, 'UNKNOWN'))), 256))
        end as supplier_key,
        case
            when uei_norm rlike '^[A-Z0-9]{12}$' then 'resolved_uei'
            else 'unresolved_name'
        end as resolution_status,
        supplier_name
    from combined
),
ranked as (
    select
        *,
        row_number() over (
            partition by supplier_key
            order by length(coalesce(supplier_name, '')) desc, supplier_name asc
        ) as _rn
    from keyed
)

select
    supplier_key,
    regexp_replace(supplier_key, '^uei:', '') as supplier_key_clean,
    supplier_name,
    -- awardee_name_clean-style: full clause up to (and including) legal suffix; null only when raw is null/empty.
    -- Removes commas and periods; collapses spaces. Keeps other characters (e.g. &) as-is.
    case
        when supplier_name is null or trim(supplier_name) = '' then null
        when regexp_extract(upper(trim(supplier_name)), '^.*\\b(INCORPORATED|CORPORATION|COMPANY|LIMITED|LLC|CORP|INC|LTD|LLP|L\\.P\\.|CO|PC)\\b\\.?', 0) is not null
             and regexp_extract(upper(trim(supplier_name)), '^.*\\b(INCORPORATED|CORPORATION|COMPANY|LIMITED|LLC|CORP|INC|LTD|LLP|L\\.P\\.|CO|PC)\\b\\.?', 0) <> ''
            then trim(regexp_replace(regexp_replace(regexp_replace(upper(trim(regexp_extract(upper(trim(supplier_name)), '^.*\\b(INCORPORATED|CORPORATION|COMPANY|LIMITED|LLC|CORP|INC|LTD|LLP|L\\.P\\.|CO|PC)\\b\\.?', 0))), '\\.(?=\\S)', ''), '[,.]', ''), '\\s+', ' '))
        else trim(regexp_replace(regexp_replace(regexp_replace(upper(trim(supplier_name)), '\\.(?=\\S)', ''), '[,.]', ''), '\\s+', ' '))
    end as supplier_name_clean,
    -- awardee_name_key-style: no punctuation (& -> AND), double spaces collapsed, suffix removed.
    trim(regexp_replace(
        regexp_replace(
            regexp_replace(
                regexp_replace(
                    regexp_replace(upper(coalesce(
                        nullif(regexp_extract(upper(trim(supplier_name)), '^.*\\b(INCORPORATED|CORPORATION|COMPANY|LIMITED|LLC|CORP|INC|LTD|LLP|L\\.P\\.|CO|PC)\\b\\.?', 0), ''),
                        supplier_name
                    )), '\\.(?=\\S)', ''),
                    '&', ' AND '
                ),
                '[^A-Z0-9 ]', ' '
            ),
            '\\b(INCORPORATED|CORPORATION|COMPANY|LIMITED|LLC|CORP|INC|LTD|LLP|CO|PC)\\b\\.?', ' '
        ),
        '\\s+', ' '
    )) as supplier_name_key,
    resolution_status
from ranked
where _rn = 1
