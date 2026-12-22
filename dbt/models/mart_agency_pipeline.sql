{{--
model: mart_agency_pipeline
description: Gold mart for agency pipeline analysis.
depends: [silver.supplier_identity, silver.contract_transaction]
materialized: table
--}}
with agency_tx as (
    select
        awarding_agency,
        naics_code,
        action_date,
        transaction_amount,
        source
    from {{ ref('silver.contract_transaction') }}
),
agency_pipeline as (
    select
        awarding_agency,
        naics_code,
        date_trunc('month', action_date) as reporting_period,
        count(*) as transaction_count,
        sum(transaction_amount) as net_transaction_action_total,
        count(distinct award_id) as distinct_awards
    from agency_tx
    group by awarding_agency, naics_code, date_trunc('month', action_date)
)
select
    agency_key,
    canonical_name,
    source_agency_name,
    sum(transaction_count) as transaction_count,
    sum(net_transaction_action_total) as net_transaction_action_total,
    count(distinct distinct_awards) as distinct_awards,
    min(reporting_period) as first_reporting_period,
    max(reporting_period) as last_reporting_period
from {{ ref('mart_agency_pipeline') }}
group by agency_key, canonical_name
{% if is_incremental() %}
where ingest_date > (select max(ingest_date) from {{ this }})
{% endif %}
{% if is_incremental() %}
{{ apply_insert_strategy(
    incremental_strategy='delete+insert',
    unique_key='agency_key'
) %}
{% endif %}
--
-- model: mart_agency_pipeline
-- Depends on: silver supplier_identity and contract_transaction
-- Materialization: table (incremental with ingest_date filter)
-- Materialization: incremental strategy with unique_key; aggregates transaction data per agency.
PY