{{ config(
    materialized='table',
    schema='silver',
    on_schema_change='append_new_columns',
    tags=['silver']
) }}

{#
    Silver agency source membership (3NF child of ``agency_identity``).

    One row per (agency_key, source_system). ``source_system`` is the logical
    source (``sam_gov`` or ``usaspending``), never an ingestion run ID.
#}

with tx as (
    select
        sha2(upper(trim(regexp_replace(awarding_agency, '[[:space:]]+', ' '))), 256) as agency_key,
        'usaspending' as source_system
    from {{ ref('contract_transaction') }}
    where awarding_agency is not null and trim(awarding_agency) <> ''
),
aw as (
    select
        sha2(upper(trim(regexp_replace(awarding_agency, '[[:space:]]+', ' '))), 256) as agency_key,
        'usaspending' as source_system
    from {{ ref('contract_award') }}
    where awarding_agency is not null and trim(awarding_agency) <> ''
),
sam as (
    select
        sha2(upper(trim(regexp_replace(agency_path, '[[:space:]]+', ' '))), 256) as agency_key,
        'sam_gov' as source_system
    from {{ ref('opportunity_snapshot') }}
    where agency_path is not null and trim(agency_path) <> ''
),
combined as (
    select * from tx
    union all
    select * from aw
    union all
    select * from sam
)

select distinct
    agency_key,
    source_system
from combined
where agency_key is not null
