{{ config(
    materialized='table',
    schema='gold',
    on_schema_change='append_new_columns',
    tags=['gold']
) }}

{#
    Gold dimension: agency hierarchy, one row per agency_key.

    Exposes canonicalized agency names and office identifiers for analyst
    reporting. Source path segments and raw lineage remain in Silver/Bronze.
#}

select
    agency_key,
    top_tier_agency_key,
    top_tier_agency_clean as top_tier_agency_name,
    sub_tier_agency_clean as sub_tier_agency_name,
    hierarchy_depth,
    contracting_office_code,
    office_symbol,
    contracting_office_name
from {{ ref('agency_identity') }}
where agency_key is not null
