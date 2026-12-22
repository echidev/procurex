{{ config(
    materialized='table',
    schema='gold',
    on_schema_change='append_new_columns',
    tags=['gold']
) }}

{#
    Gold dimension: supplier identity, one row per supplier_key.

    supplier_key is the only formal join key exposed in Gold. Supplier display
    name is the canonicalized Silver name; source alias/detail tables remain in
    Silver.
#}

select
    supplier_key,
    supplier_name_clean as supplier_name,
    case
        when resolution_status = 'resolved_uei' and supplier_key like 'uei:%'
            then substr(supplier_key, 5)
    end as supplier_uei,
    resolution_status
from {{ ref('supplier_identity') }}
where supplier_key is not null
