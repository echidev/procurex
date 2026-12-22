{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['agency_key'],
    schema='silver',
    on_schema_change='append_new_columns',
    tags=['silver']
) }}

{#
    Silver agency identity, grain is one row per ``agency_key`` (PK).

    ``agency_key`` is a deterministic hash of the normalized agency string
    (``agency_path_raw``). SAM dot-paths are parsed into hierarchy levels.
    Top-tier names are canonicalized so ``DEPT``/``X, DEPARTMENT OF`` variants
    resolve to the same ``top_tier_agency_key``. ``agency_path_raw`` preserves
    the original source string for audit/debugging. Source membership is stored
    in ``agency_source``.
#}

with base as (
    select awarding_agency as agency_raw, 'usaspending' as source_system
    from {{ ref('contract_transaction') }}
    where awarding_agency is not null and trim(awarding_agency) <> ''
    union all
    select awarding_agency, 'usaspending'
    from {{ ref('contract_award') }}
    where awarding_agency is not null and trim(awarding_agency) <> ''
    union all
    select agency_path, 'sam_gov'
    from {{ ref('opportunity_snapshot') }}
    where agency_path is not null and trim(agency_path) <> ''
),

parts as (
    select
        agency_raw,
        source_system,
        {{ agency_path_parts('agency_raw', 'source_system') }} as p
    from base
),

expanded as (
    select
        agency_raw,
        source_system,
        p,
        size(p) as depth,
        try_element_at(p, 1) as top_raw,
        try_element_at(p, 2) as sub_raw,
        try_element_at(p, size(p)) as leaf
    from parts
),

parsed as (
    select
        *,
        {{ contracting_office_code('leaf') }} as contracting_office_code,
        {{ office_symbol('leaf') }} as office_symbol
    from expanded
),

final as (
    select
        sha2(upper(trim(regexp_replace(agency_raw, '[[:space:]]+', ' '))), 256) as agency_key,
        {{ agency_display_name('top_raw') }} as top_tier_agency_clean,
        {{ top_tier_agency_key('top_raw') }} as top_tier_agency_key,
        case when depth >= 2 then {{ agency_display_name('sub_raw') }} end as sub_tier_agency_clean,
        case when depth >= 4 then array_join(slice(p, 3, depth - 3), ' > ') end as command_or_division,
        case when depth >= 4 then try_element_at(p, 3) end as major_command,
        contracting_office_code,
        office_symbol,
        case
            when depth < 3 then null
            else coalesce(
                nullif(trim(regexp_replace(
                    case
                        when office_symbol is not null and office_symbol <> ''
                            then regexp_replace(
                                case
                                    when contracting_office_code is not null and contracting_office_code <> ''
                                        then regexp_replace(leaf, '^([A-Z0-9]{4,6})\\s+', '')
                                    else leaf
                                end,
                                office_symbol,
                                ''
                            )
                        when contracting_office_code is not null and contracting_office_code <> ''
                            then regexp_replace(leaf, '^([A-Z0-9]{4,6})\\s+', '')
                        else leaf
                    end,
                    '[[:space:]]+',
                    ' '
                )), ''),
                leaf
            )
        end as contracting_office_name,
        depth as hierarchy_depth,
        trim(agency_raw) as agency_path_raw
    from parsed
),

deduped as (
    select
        *,
        row_number() over (
            partition by agency_key
            order by agency_path_raw asc
        ) as _rn
    from final
)

select
    agency_key,
    top_tier_agency_clean,
    top_tier_agency_key,
    sub_tier_agency_clean,
    command_or_division,
    major_command,
    contracting_office_code,
    office_symbol,
    contracting_office_name,
    hierarchy_depth,
    agency_path_raw
from deduped
where _rn = 1
