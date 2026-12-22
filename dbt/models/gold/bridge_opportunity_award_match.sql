{{ config(
    materialized='table',
    schema='gold',
    on_schema_change='append_new_columns',
    tags=['gold']
) }}

{#
    Gold bridge: opportunity-award match candidate, one row per match_key.

    Award identifiers are canonicalized match keys; raw source award numbers
    remain in Silver/Bronze. Human review state comes from ops.match_reviews
    via LEFT JOIN so rebuilds do not erase review decisions.
#}

select
    m.match_key,
    m.notice_id,
    m.normalized_sam_award_number as sam_award_number,
    m.normalized_award_id as award_id,
    m.usaspending_generated_internal_id as generated_internal_id,
    m.match_status,
    m.match_method,
    m.match_score,
    m.usaspending_uei as supplier_uei,
    m.same_awarding_agency,
    m.same_date,
    coalesce(r.review_status, 'pending_review') as review_status
from {{ ref('procurement_opportunity_award_match') }} as m
left join {{ ref('match_reviews') }} as r
    on m.match_key = r.match_key
