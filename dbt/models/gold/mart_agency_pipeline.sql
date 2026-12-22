{{ config(
    materialized='table',
    schema='gold',
    on_schema_change='append_new_columns',
    tags=['gold']
) }}

{#
    Gold mart: agency transaction pipeline, grain
    (agency_key, naics_code, reporting_period).

    Uses canonical agency dimension names only. Null agency keys are excluded
    because they cannot be attributed to a known agency.
#}

with tx as (
    select
        agency_key,
        naics_code,
        action_date,
        transaction_amount,
        generated_internal_id
    from {{ ref('fact_contract_transaction') }}
    where agency_key is not null
),

bucketed as (
    select
        agency_key,
        naics_code,
        date_format(action_date, 'yyyy-MM') as reporting_period,
        count(*) as transaction_count,
        sum(transaction_amount) as net_transaction_action_total,
        count(distinct generated_internal_id) as distinct_awards
    from tx
    group by
        agency_key,
        naics_code,
        date_format(action_date, 'yyyy-MM')
)

select
    b.agency_key,
    d.top_tier_agency_name,
    b.naics_code,
    b.reporting_period,
    b.transaction_count,
    b.net_transaction_action_total,
    b.distinct_awards
from bucketed as b
left join {{ ref('dim_agency') }} as d
    on d.agency_key = b.agency_key
