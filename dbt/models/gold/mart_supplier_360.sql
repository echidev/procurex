{{ config(
    materialized='table',
    schema='gold',
    on_schema_change='append_new_columns',
    tags=['gold']
) }}

{#
    Gold mart: supplier spend footprint, one row per supplier_key.

    Starts from dim_supplier so suppliers without matching transactions remain
    visible. Transaction metrics are sums of transaction action amounts, not
    award totals or outlays.
#}

with tx as (
    select
        supplier_key,
        transaction_amount,
        generated_internal_id,
        action_date
    from {{ ref('fact_contract_transaction') }}
    where supplier_key is not null
),

aggregated as (
    select
        supplier_key,
        count(*) as transaction_count,
        sum(transaction_amount) as net_transaction_action_total,
        count(distinct generated_internal_id) as distinct_awards,
        min(action_date) as first_action_date,
        max(action_date) as last_action_date
    from tx
    group by supplier_key
)

select
    d.supplier_key,
    d.supplier_name,
    d.resolution_status,
    coalesce(a.transaction_count, 0) as transaction_count,
    coalesce(a.net_transaction_action_total, 0) as net_transaction_action_total,
    coalesce(a.distinct_awards, 0) as distinct_awards,
    a.first_action_date,
    a.last_action_date
from {{ ref('dim_supplier') }} as d
left join aggregated as a using (supplier_key)
