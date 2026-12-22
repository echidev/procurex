{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['notice_id'],
    schema='silver',
    on_schema_change='append_new_columns',
    tags=['silver']
) }}

{#
    Silver: current SAM.gov opportunity per notice.

    Grain is one row per ``notice_id`` (the latest observed version). Lineage
    columns stay in Bronze only. Awardee name/title/agency helpers are derived
    in-stage to keep Silver columns consistent with the standards requested.
#}

with src as (
    select
        notice_id,
        observed_at,
        payload_hash,
        payload_json
    from {{ source('bronze', 'sam_opportunity_observation') }}
),

raw as (
    select
        coalesce(
            notice_id,
            get_json_object(payload_json, '$.noticeId'),
            get_json_object(payload_json, '$.noticeid')
        ) as notice_id,
        get_json_object(payload_json, '$.solicitationNumber') as solicitation_number,
        get_json_object(payload_json, '$.title') as title,
        get_json_object(payload_json, '$.type') as notice_type,
        get_json_object(payload_json, '$.baseType') as base_type,
        try_to_date(coalesce(
            get_json_object(payload_json, '$.postedDate'),
            get_json_object(payload_json, '$.publishDate')
        )) as posted_date,
        -- publishDate is absent in current SAM payloads; default to postedDate/createdDate fields.
        try_to_date(coalesce(
            get_json_object(payload_json, '$.publishDate'),
            get_json_object(payload_json, '$.postedDate'),
            get_json_object(payload_json, '$.createdDate')
        )) as publish_date,
        try_to_date(get_json_object(payload_json, '$.responseDeadLine')) as response_deadline,
        try_to_date(get_json_object(payload_json, '$.archiveDate')) as archive_date,
        lower(trim(get_json_object(payload_json, '$.active'))) in ('yes', 'true', 'y', '1') as is_active,
        nullif(regexp_replace(
            coalesce(
                get_json_object(payload_json, '$.naicsCode'),
                get_json_object(payload_json, '$.naics')
            ),
            '[^0-9]',
            ''
        ), '') as naics_code,
        get_json_object(payload_json, '$.classificationCode') as classification_code,
        coalesce(
            get_json_object(payload_json, '$.award.number'),
            get_json_object(payload_json, '$.awardNumber')
        ) as award_number,
        try_to_date(get_json_object(payload_json, '$.award.date')) as award_date,
        try_cast(get_json_object(payload_json, '$.award.amount') as decimal(18, 2)) as award_amount,
        trim(coalesce(
            get_json_object(payload_json, '$.award.awardee.name'),
            get_json_object(payload_json, '$.awardee.name')
        )) as awardee_name_raw,
        coalesce(get_json_object(payload_json, '$.award.awardee.location.city.name'), get_json_object(payload_json, '$.award.awardee.location.city')) as awardee_city_raw,
        get_json_object(payload_json, '$.award.awardee.location.city.code') as awardee_city_code,
        get_json_object(payload_json, '$.award.awardee.location.state.name') as awardee_state_raw,
        get_json_object(payload_json, '$.award.awardee.location.state.code') as awardee_state_code_raw,
        get_json_object(payload_json, '$.award.awardee.location.country.name') as awardee_country_raw,
        get_json_object(payload_json, '$.award.awardee.location.country.code') as awardee_country_code_raw,
        get_json_object(payload_json, '$.award.awardee.location.zip') as awardee_zip,
        coalesce(
            get_json_object(payload_json, '$.fullParentPathName'),
            get_json_object(payload_json, '$.departmentName'),
            get_json_object(payload_json, '$.organizationName')
        ) as agency_path,
        observed_at,
        payload_hash
    from src
),

location as (
    select
        *,
        initcap(awardee_city_raw) as awardee_city,
        regexp_replace({{ us_state_name('awardee_state_raw') }}, ' Of ', ' of ') as awardee_state
    from raw
),

location2 as (
    select
        *,
        coalesce(
            nullif(trim(awardee_state_code_raw), ''),
            {{ us_state_code('awardee_state_raw') }}
        ) as awardee_state_code,
        case
            when upper(trim(awardee_country_raw)) in ('USA','UNITED STATES','UNITED STATES OF AMERICA','US') then 'United States'
            when {{ us_state_code('awardee_country_raw') }} is not null then 'United States'
            when awardee_country_raw is null or trim(awardee_country_raw) = '' then null
            else initcap(awardee_country_raw)
        end as awardee_country,
        case
            when upper(trim(awardee_country_code_raw)) = 'USA' then 'USA'
            when {{ us_state_code('awardee_country_raw') }} is not null then 'USA'
            when upper(trim(awardee_country_raw)) in ('USA','UNITED STATES','UNITED STATES OF AMERICA','US') then 'USA'
            when awardee_country_code_raw is null or trim(awardee_country_code_raw) = '' then null
            else upper(trim(awardee_country_code_raw))
        end as awardee_country_code
    from location
),

names as (
    select
        *,
        upper(trim(awardee_name_raw)) as awardee_name,
        nullif(trim(regexp_replace(regexp_replace(upper(trim(awardee_name_raw)), '&amp;', ' AND'), '&', ' AND')), '') as awardee_amp_fixed,
        regexp_extract(
            upper(trim(awardee_name_raw)),
            '^.*\\b(INCORPORATED|CORPORATION|COMPANY|LIMITED|LLC|CORP|INC|LTD|LLP|L\\.P\\.|CO|PC)\\b\\.?',
            0
        ) as awardee_name_clean_raw,
        regexp_extract(
            upper(trim(awardee_name_raw)),
            '^.*\\b(INCORPORATED|CORPORATION|COMPANY|LIMITED|LLC|CORP|INC|LTD|LLP|L\\.P\\.|CO|PC)\\b\\.?\\s*(.*)$',
            2
        ) as awardee_address_raw
    from location2
),

names2 as (
    select
        *,
        -- awardee_name_clean: full clause up to (and including) legal suffix; null only when raw is null/empty.
        -- Removes commas and periods; collapses spaces. Keeps other characters (e.g. &) as-is.
        case
            when awardee_name_raw is null or trim(awardee_name_raw) = '' then null
            when awardee_name_clean_raw is not null and awardee_name_clean_raw <> ''
                then trim(regexp_replace(regexp_replace(upper(trim(awardee_name_clean_raw)), '[,.]', ''), '\\s+', ' '))
            else trim(regexp_replace(regexp_replace(upper(trim(awardee_name_raw)), '[,.]', ''), '\\s+', ' '))
        end as awardee_name_clean,
        -- awardee_name_key: no punctuation (& -> AND), double spaces collapsed, suffix removed.
        trim(regexp_replace(
            regexp_replace(
                regexp_replace(
                    regexp_replace(
                        upper(coalesce(awardee_name_clean_raw, awardee_name_raw)),
                        '&', ' AND '
                    ),
                    '[^A-Z0-9 ]', ' '
                ),
                '\\b(INCORPORATED|CORPORATION|COMPANY|LIMITED|LLC|CORP|INC|LTD|LLP|CO|PC)\\b\\.?', ' '
            ),
            '\\s+', ' '
        )) as awardee_name_key,
        -- awardee_address_extracted: uppercase text after legal suffix, null if empty/missing.
        nullif(trim(awardee_address_raw), '') as awardee_address_extracted
    from names
),

titles as (
    select
        *,
        nullif(regexp_extract(trim(title), '^([A-Za-z0-9]{1,4})--', 1), '') as extracted_psc_prefix
    from names2
),

titles2 as (
    select
        *,
        trim(regexp_replace(
            regexp_replace(
                case
                    when extracted_psc_prefix is not null then regexp_replace(trim(title), '^[A-Za-z0-9]{1,4}--\\s*', '')
                    else trim(title)
                end,
                '\\s+', ' '
            ),
            '\\|\\s*$', ''
        )) as title_clean
    from titles
),

agency as (
    select
        *,
        case
            when agency_path is not null then {{ agency_path_parts('agency_path', "'sam_gov'") }}
            else array(null)
        end as p
    from titles2
),

agency_parsed as (
    select
        *,
        size(p) as agency_depth,
        try_element_at(p, 1) as top_raw,
        try_element_at(p, 2) as sub_raw,
        try_element_at(p, size(p)) as leaf
    from agency
),

agency_derived as (
    select
        *,
        {{ agency_display_name('top_raw') }} as top_tier_agency_clean,
        {{ agency_display_name('sub_raw') }} as sub_tier_agency_clean,
        case when agency_depth >= 4 then try_element_at(p, 3) end as major_command_raw,
        {{ contracting_office_code('leaf') }} as contracting_office_code,
        {{ office_symbol('leaf') }} as office_symbol
    from agency_parsed
),

agency_final as (
    select
        *,
        {{ top_tier_agency_key('top_raw') }} as top_tier_agency_key,
        case when major_command_raw is not null then upper(trim(major_command_raw)) end as major_command,
        case when contracting_office_code is not null and contracting_office_code <> '' then upper(trim(contracting_office_code)) end as contracting_office_code_upper
    from agency_derived
),

agency_name as (
    select
        *,
        nullif(trim(regexp_replace(
            regexp_replace(
                coalesce(
                    case
                        when agency_depth < 3 then null
                        else leaf
                    end,
                    ''
                ),
                '^([A-Z0-9]{4,6})\\s+', ''
            ),
            coalesce(office_symbol, ''),
            ''
        )), '') as contracting_office_name_raw
    from agency_final
),

agency_office as (
    select
        *,
        case
            when agency_depth < 3 or contracting_office_name_raw is null or contracting_office_name_raw = ''
                then null
            else upper(trim(regexp_replace(contracting_office_name_raw, '\\s+', ' ')))
        end as contracting_office_name
    from agency_name
),

zip_stage as (
    select
        *,
        case
            when awardee_zip is null or trim(awardee_zip) = '' then null
            when instr(awardee_zip, '-') > 0 then substring(awardee_zip, 1, instr(awardee_zip, '-') - 1)
            else awardee_zip
        end as awardee_zip5,
        case
            when awardee_zip is null or trim(awardee_zip) = '' then null
            when instr(awardee_zip, '-') > 0 then substring(awardee_zip, instr(awardee_zip, '-') + 1)
            else null
        end as awardee_zip4_ext
    from agency_office
),

solicitation as (
    select
        *,
        upper(trim(solicitation_number)) as solicitation_number_clean,
        regexp_replace(upper(trim(solicitation_number)), '[^A-Z0-9]', '') as solicitation_number_key
    from zip_stage
),

ranked as (
    select
        *,
        row_number() over (
            partition by notice_id
            order by observed_at desc, payload_hash desc
        ) as _rn
    from solicitation
    where notice_id is not null
)

select
    notice_id,
    solicitation_number,
    solicitation_number_clean,
    solicitation_number_key,
    {{ normalize_award_id('award_number') }} as normalized_sam_award_number,
    upper(trim(notice_type)) as notice_type_code,
    upper(trim(base_type)) as base_type_code,
    upper(trim(classification_code)) as classification_code_clean,
    case when solicitation_number_clean is not null
              and length(solicitation_number_clean) between 8 and 30
              and solicitation_number_clean rlike '^[A-Z0-9][A-Z0-9-]*[A-Z0-9]$'
            then true else false end as is_standard_piid,
    title,
    title_clean,
    extracted_psc_prefix,
    notice_type,
    base_type,
    posted_date,
    publish_date,
    response_deadline,
    archive_date,
    is_active,
    naics_code,
    classification_code,
    award_number,
    award_date,
    award_amount,
    awardee_name,
    awardee_name_clean,
    awardee_name_key,
    awardee_address_extracted,
    awardee_city,
    awardee_city_code,
    awardee_state,
    awardee_state_code,
    awardee_country,
    awardee_country_code,
    awardee_zip,
    awardee_zip5,
    awardee_zip4_ext,
    case
        when agency_path is not null and trim(agency_path) <> ''
            then sha2(upper(trim(regexp_replace(agency_path, '[[:space:]]+', ' '))), 256)
    end as agency_key,
    agency_path,
    top_tier_agency_key,
    top_tier_agency_clean,
    sub_tier_agency_clean,
    agency_depth as hierarchy_depth,
    major_command,
    contracting_office_code_upper as contracting_office_code,
    contracting_office_name,
    observed_at
from ranked
where _rn = 1
