{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['match_key'],
    schema='silver',
    on_schema_change='append_new_columns',
    tags=['silver']
) }}

{#
    Silver opportunity-to-award match candidates, grain one row per
    ``match_key``.

    Deterministic policy:
    - ``exact``: normalized award identifier matches exactly and context is
      compatible or unknown.
    - ``candidate``: identifier matches but corroborating agency/date evidence
      disagrees; retained for review, never promoted automatically.
    - ``conflict``: identifier matches but the award side has multiple distinct
      award identities or recipient UEIs for the same normalized identifier.
    - ``unmatched``: SAM has an award number but no USAspending award matched.
    - ``not_applicable``: SAM has no award number.

    Evidence is typed, not JSON. Human review state is owned by
    ``ops.match_reviews`` and joined only in Gold.
#}

with opportunities as (
    select
        notice_id,
        award_number as sam_award_number,
        {{ normalize_award_id('award_number') }} as normalized_sam_award_number,
        coalesce(agency_path, '') as sam_agency,
        top_tier_agency_key as sam_top_tier_agency_key,
        award_date as sam_award_date
    from {{ ref('opportunity_snapshot') }}
    where notice_id is not null
),

awards as (
    select
        min(award_id) as usa_award_id,
        normalized_award_id as usa_normalized_award_id,
        generated_internal_id as usa_generated_internal_id,
        upper(trim(coalesce(recipient_uei, ''))) as usa_uei,
        coalesce(awarding_agency, '') as usa_agency,
        {{ top_tier_agency_key('awarding_agency') }} as usa_top_tier_agency_key,
        max(start_date) as usa_start_date
    from {{ ref('contract_award') }}
    where normalized_award_id is not null
      and trim(normalized_award_id) <> ''
    group by
        normalized_award_id,
        generated_internal_id,
        upper(trim(coalesce(recipient_uei, ''))),
        coalesce(awarding_agency, ''),
        {{ top_tier_agency_key('awarding_agency') }}
),

pairs as (
    select
        o.notice_id,
        o.sam_award_number,
        o.normalized_sam_award_number,
        o.sam_agency,
        o.sam_top_tier_agency_key,
        o.sam_award_date,
        a.usa_award_id,
        a.usa_normalized_award_id,
        a.usa_generated_internal_id,
        a.usa_uei,
        a.usa_agency,
        a.usa_top_tier_agency_key,
        a.usa_start_date
    from opportunities o
    left join awards a
        on o.normalized_sam_award_number = a.usa_normalized_award_id
        and o.normalized_sam_award_number <> ''
),

award_variants as (
    select
        normalized_sam_award_number,
        count(distinct usa_generated_internal_id) as award_identity_variants,
        count(distinct nullif(usa_uei, '')) as uei_variants
    from pairs
    where usa_normalized_award_id is not null
    group by normalized_sam_award_number
),

evaluated as (
    select
        p.*,
        coalesce(v.award_identity_variants, 0) as award_identity_variants,
        coalesce(v.uei_variants, 0) as uei_variants,
        (coalesce(p.normalized_sam_award_number, '') <> '') as has_award,
        (p.sam_top_tier_agency_key is not null
            and p.usa_top_tier_agency_key is not null
            and p.sam_top_tier_agency_key = p.usa_top_tier_agency_key) as same_agency,
        (p.sam_top_tier_agency_key is not null
            and p.usa_top_tier_agency_key is not null
            and p.sam_top_tier_agency_key <> p.usa_top_tier_agency_key) as agency_conflict,
        (p.sam_award_date is not null and p.usa_start_date is not null
            and abs(datediff(p.sam_award_date, p.usa_start_date)) <= 30) as same_date,
        (p.sam_award_date is not null and p.usa_start_date is not null
            and abs(datediff(p.sam_award_date, p.usa_start_date)) > 30) as date_conflict,
        abs(datediff(p.sam_award_date, p.usa_start_date)) as date_distance_days
    from pairs p
    left join award_variants v
        on p.normalized_sam_award_number = v.normalized_sam_award_number
),

classified as (
    select
        *,
        case
            when not has_award then 'not_applicable'
            when usa_normalized_award_id is null then 'unmatched'
            when award_identity_variants > 1 or uei_variants > 1 then 'conflict'
            when agency_conflict and date_conflict then 'candidate'
            else 'exact'
        end as match_status,
        case
            when not has_award then 'missing_award_identifier'
            when usa_normalized_award_id is null then 'no_exact_award_match'
            when award_identity_variants > 1 then 'multiple_award_identities'
            when uei_variants > 1 then 'multiple_recipient_ueis'
            when agency_conflict and date_conflict then 'exact_id_context_disagrees'
            when same_agency and same_date then 'exact_award_id_agency_date_match'
            when same_agency then 'exact_award_id_agency_match'
            when same_date then 'exact_award_id_date_match'
            else 'exact_award_id'
        end as match_method,
        case
            when not has_award or usa_normalized_award_id is null then 0
            when award_identity_variants > 1 or uei_variants > 1 then 50
            when agency_conflict and date_conflict then 60
            when same_agency and same_date then 100
            when same_agency or same_date then 90
            else 80
        end as match_score
    from evaluated
)

select
    md5(concat_ws(
        '|',
        notice_id,
        coalesce(usa_normalized_award_id, '__NONE__'),
        coalesce(usa_generated_internal_id, ''),
        coalesce(usa_uei, ''),
        coalesce(usa_agency, ''),
        match_method
    )) as match_key,
    notice_id,
    sam_award_number,
    normalized_sam_award_number,
    usa_award_id as usaspending_award_id,
    usa_normalized_award_id as normalized_award_id,
    usa_generated_internal_id as usaspending_generated_internal_id,
    match_status,
    match_method,
    match_score,
    usa_uei as usaspending_uei,
    same_agency as same_awarding_agency,
    same_date,
    agency_conflict,
    date_conflict,
    date_distance_days,
    award_identity_variants,
    uei_variants
from classified
