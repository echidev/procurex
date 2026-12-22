{{--
model: match_opportunity_award
description: Golden bridge table for opportunity-award relationships.
depends: [silver.procurement_opportunity_award_match]
materialized: table
--}}
with parsed as (
    select
        notice_id,
        award_id,
        match_status,
        match_method,
        match_score,
        match_evidence,
        matched_at,
        review_status
    from {{ ref('silver.procurement_opportunity_award_match') }}
)
select
    notice_id,
    award_id,
    match_status,
    match_method,
    match_score,
    match_evidence,
    matched_at,
    review_status
from parsed
where notice_id is not null

-- model: match_opportunity_award
-- Depends on: silver procurement_opportunity_award_match
-- Materialization: table (full refresh)
-- Tests: not_null on notice_id, award_id; accepted values on match_status
-- Materialization: full refresh ensures clean bridge records.
PY