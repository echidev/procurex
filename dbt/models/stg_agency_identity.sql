{#
model: stg_agency_identity
description: Parsed agency identity from transactions and awards.
depends: [bronze.agency_identity]
materialized: incremental
unique_key: agency_key
#}
with parsed as (
    select
        agency_key,
        canonical_name,
        source_agency_name,
        source_systems,
        resolution_status
    from {{ ref('bronze.agency_identity') }}
)
select *
from parsed
where agency_key is not null
{% if is_incremental() %}
where ingest_date > (select max(ingest_date) from {{ this }})
{% endif %}
