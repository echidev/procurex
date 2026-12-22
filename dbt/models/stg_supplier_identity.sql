{#
model: stg_supplier_identity
description: Parsed supplier identity from transactions and awards.
depends: [silver.contract_transaction]
materialized: table
unique_key: supplier_key
#}
select distinct
    supplier_key,
    upper(trim(coalesce(recipient_uei, ''))) as uei,
    recipient_name as supplier_name,
    case when recipient_uei is not null and trim(recipient_uei) <> '' then 'resolved_uei' else 'unresolved_name' end as resolution_status,
    array(recipient_name) as name_aliases,
    array('usaspending') as source_systems,
    null as last_source_run_id
from {{ ref('contract_transaction') }}
where supplier_key is not null
