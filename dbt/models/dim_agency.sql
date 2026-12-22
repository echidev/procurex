{{--
model: dim_agency
description: Gold dimension for agencies.
depends: [silver.agency_identity]
materialized: table
--}}
select
    agency_key,
    canonical_name,
    source_agency_name,
    source_systems,
    resolution_status
from {{ ref('stg_agency_identity') }}
where agency_key is not null

-- model: dim_agency
-- Depends on: silver agency_identity
-- Materialization: table (full refresh)
-- Tests: not_null on agency_key; unique on agency_key
-- Materialization: full refresh ensures clean dimension snapshot.
PY