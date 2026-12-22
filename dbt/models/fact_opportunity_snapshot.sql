{{--
model: fact_opportunity_snapshot
description: Gold fact table for opportunity snapshots.
depends: [silver.opportunity_snapshot]
materialized: table
--}}
select
    notice_id,
    observed_at,
    payload_hash,
    solicitation_number,
    title,
    notice_type,
    posted_date,
    response_deadline,
    archive_date,
    active,
    naics_code,
    classification_code,
    award_number,
    award_date,
    award_amount,
    awardee_uei,
    awardee_name,
    agency_path,
    source,
    source_run_id,
    ingest_date,
    object_uri
from {{ ref('stg_sam_opportunities') }}
where notice_id is not null

-- model: fact_opportunity_snapshot
-- Depends on: silver opportunity_snapshot
-- Materialization: table (full refresh)
-- Tests: not_null on notice_id; unique_combination on notice_id, observed_at, payload_hash
-- Materialization: full refresh ensures clean gold snapshot.
PY