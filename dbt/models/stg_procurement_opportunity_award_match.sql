{{--
model: stg_procurement_opportunity_award_match
description: Opportunity-award match pairs with deterministic statuses.
depends: [silver.procurement_opportunity_award_match]
materialized: incremental
unique_key: notice_id, award_id, match_method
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
select *
from parsed
where notice_id is not null
{% if is_incremental() %}
where matched_at > (select max(matched_at) from {{ this }})
{% endif %}
{% if is_incremental() %}
{{ apply_insert_strategy(
    incremental_strategy='delete+insert',
    unique_key='notice_id, award_id, match_method'
) %}
{% endif %}
--
-- model: stg_procurement_opportunity_award_match
-- Depends on: silver procurement table
-- Materialization: incremental (delete+insert)
-- Unique key: notice_id, award_id, match_method
-- Tests: not_null on notice_id, award_id; accepted_values on match_status
-- Materialization: delete+insert ensures clean match records per run.
PY