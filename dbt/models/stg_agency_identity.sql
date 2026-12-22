{#
model: stg_agency_identity
description: Parsed agency identity from transactions and awards.
depends: [silver.contract_transaction]
materialized: table
unique_key: agency_key
#}
select distinct
    agency_key,
    upper(trim(coalesce(awarding_agency, ''))) as canonical_name,
    awarding_agency as source_agency_name,
    array('usaspending') as source_systems,
    case when agency_key is not null then 'resolved' else 'unresolved' end as resolution_status
from {{ ref('contract_transaction') }}
where agency_key is not null
