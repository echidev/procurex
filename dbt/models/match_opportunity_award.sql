{#
    Bridge: opportunity-to-award match (gold/bridge target). Grain one row per match_key.
    Depends on silver.procurement_opportunity_award_match.
#}
{{ config(
    materialized='table',
    schema='gold',
    on_schema_change='append_new_columns',
    tags=['gold']
) }}

select
    match_key,
    notice_id,
    sam_award_number,
    normalized_sam_award_number,
    usaspending_award_id,
    normalized_award_id,
    usaspending_generated_internal_id,
    match_status,
    match_method,
    match_score,
    usaspending_uei,
    same_awarding_agency,
    same_date,
    agency_conflict,
    date_conflict,
    date_distance_days,
    award_identity_variants,
    uei_variants
from {{ ref('procurement_opportunity_award_match') }}
