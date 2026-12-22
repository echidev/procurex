{{ config(
    materialized='table',
    schema='gold',
    on_schema_change='append_new_columns',
    tags=['gold']
) }}

{#
    Gold dimension: PSC code canonical description, one row per psc_code.

    Canonical rule: most frequent cleaned description per code; tie-break
    longer description, then lexical. Source conflicts remain in Silver/fact.
#}

with base as (
    select
        upper(trim(psc_code)) as psc_code,
        coalesce(
            psc_code_description_clean,
            nullif(trim(regexp_replace(psc_code_description, '\\s+', ' ')), '')
        ) as psc_description
    from {{ ref('contract_transaction') }}
    where psc_code is not null
      and trim(psc_code) <> ''
),

counts as (
    select
        psc_code,
        psc_description,
        count(*) as description_count
    from base
    where psc_description is not null
      and trim(psc_description) <> ''
    group by 1, 2
),

ranked as (
    select
        psc_code,
        psc_description,
        description_count,
        row_number() over (
            partition by psc_code
            order by description_count desc, length(psc_description) desc, psc_description asc
        ) as rn
    from counts
)

select
    psc_code,
    psc_description,
    description_count
from ranked
where rn = 1
