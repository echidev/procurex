{{ config(
    materialized='table',
    schema='gold',
    on_schema_change='append_new_columns',
    tags=['gold']
) }}

{#
    Gold fact: current SAM opportunity snapshot, one row per notice_id.

    Source values are exposed through normalized/canonicalized Silver fields
    only. Agency attributes are resolved through dim_agency via agency_key.
#}

select
    notice_id,
    observed_at,
    solicitation_number_clean as solicitation_number,
    title_clean as title,
    upper(trim(notice_type)) as notice_type,
    upper(trim(base_type)) as base_type,
    posted_date,
    publish_date,
    response_deadline,
    archive_date,
    is_active,
    naics_code,
    upper(trim(classification_code)) as psc_code,
    {{ normalize_award_id('award_number') }} as award_number,
    award_date,
    award_amount,
    awardee_name_clean as awardee_name,
    awardee_city,
    awardee_city_code,
    awardee_state,
    awardee_state_code,
    awardee_country,
    awardee_country_code,
    awardee_zip5,
    awardee_zip4_ext as awardee_zip4,
    agency_key
from {{ ref('opportunity_snapshot') }}
where notice_id is not null
