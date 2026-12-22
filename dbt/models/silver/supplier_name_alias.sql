{{ config(
    materialized='table',
    schema='silver',
    on_schema_change='append_new_columns',
    tags=['silver']
) }}

{#
    Silver supplier name aliases (3NF child of ``supplier_identity``).

    One row per (supplier_key, supplier_name). Names are trimmed and
    deduplicated; empty names are excluded. Name normalization mirrors
    ``supplier_identity``.
#}

with tx as (
    select
        case
            when upper(trim(recipient_uei)) rlike '^[A-Z0-9]{12}$'
                then concat('uei:', upper(trim(recipient_uei)))
            else concat('name:', sha2(upper(trim(coalesce(recipient_name, 'UNKNOWN'))), 256))
        end as supplier_key,
        trim(recipient_name) as supplier_name
    from {{ ref('contract_transaction') }}
),
aw as (
    select
        case
            when upper(trim(recipient_uei)) rlike '^[A-Z0-9]{12}$'
                then concat('uei:', upper(trim(recipient_uei)))
            else concat('name:', sha2(upper(trim(coalesce(recipient_name, 'UNKNOWN'))), 256))
        end as supplier_key,
        trim(recipient_name) as supplier_name
    from {{ ref('contract_award') }}
),
sam as (
    select
        concat('name:', sha2(upper(trim(coalesce(awardee_name, 'UNKNOWN'))), 256)) as supplier_key,
        trim(awardee_name) as supplier_name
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
cleaned as (
    select distinct
        supplier_key,
        supplier_name
    from combined
    where supplier_key is not null
      and supplier_name is not null
      and trim(supplier_name) <> ''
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
    )) as supplier_name_key
from cleaned
