{{ config(
    materialized='table',
    schema='silver',
    on_schema_change='append_new_columns',
    tags=['silver']
) }}

{#
    Silver supplier source membership (3NF child of ``supplier_identity``).

    One row per (supplier_key, source_system). Source values are the logical
    source systems (e.g. ``usaspending``), not ingestion run IDs.
#}

with tx as (
    select
        case
            when upper(trim(recipient_uei)) rlike '^[A-Z0-9]{12}$'
                then concat('uei:', upper(trim(recipient_uei)))
            else concat('name:', sha2(upper(trim(coalesce(recipient_name, 'UNKNOWN'))), 256))
        end as supplier_key,
        'usaspending' as source_system
    from {{ ref('contract_transaction') }}
    where coalesce(trim(recipient_name), '') <> ''
       or coalesce(trim(recipient_uei), '') <> ''
),
aw as (
    select
        case
            when upper(trim(recipient_uei)) rlike '^[A-Z0-9]{12}$'
                then concat('uei:', upper(trim(recipient_uei)))
            else concat('name:', sha2(upper(trim(coalesce(recipient_name, 'UNKNOWN'))), 256))
        end as supplier_key,
        'usaspending' as source_system
    from {{ ref('contract_award') }}
    where coalesce(trim(recipient_name), '') <> ''
       or coalesce(trim(recipient_uei), '') <> ''
),
sam as (
    select
        concat('name:', sha2(upper(trim(coalesce(awardee_name, 'UNKNOWN'))), 256)) as supplier_key,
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
)

select distinct
    supplier_key,
    regexp_replace(supplier_key, '^uei:', '') as supplier_key_clean,
    source_system
from combined
where supplier_key is not null
  and source_system is not null
