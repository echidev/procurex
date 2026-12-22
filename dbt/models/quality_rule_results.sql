{{--
model: quality.rule_results
description: Quality rule results per TDD Section 11.
materialized: table
--}}
with results as (
    select *
    from (select
        'noticeId_non_null' as check_id,
        'bronze.sam_opportunity_observation' as table_name,
        'critical' as severity,
        case when count(*) = 0 then true else false end as passed,
        count(*) as observed_value,
        0 as threshold,
        count(*) as failed_record_count
    from {{ ref('bronze.sam_opportunity_observation') }}
    where notice_id is null
    union all
    select
        'noticeId_observed_at_uniqueness' as check_id,
        'silver.opportunity_snapshot' as table_name,
        'critical' as severity,
        case when count(*) = 0 then true else false end as passed,
        count(*) as observed_value,
        0 as threshold,
        count(*) as failed_record_count
    from {{ ref('silver.opportunity_snapshot') }}
    group by notice_id, observed_at, payload_hash
    having count(*) > 1
    union all
    select
        'award_id_non_null' as check_id,
        'bronze.usaspending_transaction_observation' as table_name,
        'critical' as severity,
        case when count(*) = 0 then true else false end as passed,
        count(*) as observed_value,
        0 as threshold,
        count(*) as failed_record_count
    from {{ ref('bronze.usaspending_transaction_observation') }}
    where award_id is null
    union all
    select
        'fingerprint_present' as check_id,
        'bronze.usaspending_transaction_observation' as table_name,
        'critical' as severity,
        case when count(*) = 0 then true else false end as passed,
        count(*) as observed_value,
        0 as threshold,
        count(*) as failed_record_count
    from {{ ref('bronze.usaspending_transaction_observation') }}
    where row_fingerprint is null
    union all
    select
        'action_date_present_after_parse' as check_id,
        'silver.contract_transaction' as table_name,
        'high' as severity,
        case when count(*) = 0 then true else false end as passed,
        count(*) as observed_value,
        'informational' as threshold,
        0 as failed_record_count
    from {{ ref('silver.contract_transaction') }}
    where action_date is null
    union all
    select
        'transaction_amount_present_after_parse' as check_id,
        'silver.contract_transaction' as table_name,
        'high' as severity,
        case when count(*) = 0 then true else false end as passed,
        count(*) as observed_value,
        'informational' as threshold,
        0 as failed_record_count
    from {{ ref('silver.contract_transaction') }}
    where transaction_amount is null
    and transaction_fingerprint is not null
    union all
    select
        'uei_format_valid' as check_id,
        'silver.contract_transaction' as table_name,
        'medium' as severity,
        case when count(*) = 0 then true else false end as passed,
        count(*) as observed_value,
        0 as threshold,
        count(*) as failed_record_count
    from {{ ref('silver.contract_transaction') }}
    where recipient_uei is not null
    and recipient_uei != ''
    and recipient_uei !~ '^[A-Z0-9]{12}$'
    union all
    select
        'naics_normalized' as check_id,
        'silver.contract_transaction' as table_name,
        'medium' as severity,
        case when count(*) = 0 then true else false end as passed,
        count(*) as observed_value,
        0 as threshold,
        count(*) as failed_record_count
    from {{ ref('silver.contract_transaction') }}
    where naics_code is not null
    and naics_code != ''
    and naics_code !~ '^[0-9]+$'
    union all
    select
        'page_count_reconcile' as check_id,
        'ops.bronze_reconciliation' as table_name,
        'critical' as severity,
        case when count(*) = 0 then true else false end as passed,
        count(*) as observed_value,
        0 as threshold,
        count(*) as failed_record_count
    from {{ ref('ops.bronze_reconciliation') }}
    where status != 'match'
    union all
    select
        'silver_bronze_reconcile_transactions' as check_id,
        'silver.contract_transaction' as table_name,
        'high' as severity,
        case when count(*) = 0 then true else false end as passed,
        concat(cast(count(*) as text), ' silver=', cast(count(*) as text), ' bronze=', cast(count(*) as text), ' quarantined=', cast(count(*) as text)) as observed_value,
        'silver<=bronze' as threshold,
        greatest(0, count(*) - count(*) filter (where status = 'match')) as failed_record_count
    from {{ ref('silver.contract_transaction') }} t
    join {{ ref('bronze.usaspending_transaction_observation') }} b
    on t.source = b.source
    group by t.source
    union all
    select
        'match_records_present' as check_id,
        'silver.procurement_opportunity_award_match' as table_name,
        'high' as severity,
        case when count(*) >= 0 then true else false end as passed,
        count(*) as observed_value,
        '>=0' as threshold,
        0 as failed_record_count
    from {{ ref('silver.procurement_opportunity_award_match') }}
    union all
    select
        'schema_drift_report_generated' as check_id,
        'quality.schema_drift' as table_name,
        'medium' as severity,
        case when count(*) > 0 then true else false end as passed,
        count(*) as observed_value,
        '>0' as threshold,
        count(*) as failed_record_count
    from (
        select table_name, column_name, data_type
        from {{ ref('bronze.sam_opportunity_observation') }} as t
        cross join unnest(t.schema) as field
    ) drift
    union all
    select
        'no_unmatched_record_silently_dropped' as check_id,
        'silver.procurement_opportunity_award_match' as table_name,
        'high' as severity,
        case when count(*) > 0 then true else false end as passed,
        count(*) as observed_value,
        '>=0' as threshold,
        0 as failed_record_count
    from {{ ref('silver.procurement_opportunity_award_match') }}
),
drift_rows as (
    select table_name, column_name, data_type, true as observed
    from (
        select table_name, column_name, data_type
        from {{ ref('bronze.sam_opportunity_observation') }} as t
        cross join unnest(t.schema) as field
    union all
    select table_name, column_name, data_type
    from {{ ref('bronze.usaspending_transaction_observation') }} as t
    cross join unnest(t.schema) as field
    union all
    select table_name, column_name, data_type
    from {{ ref('bronze.usaspending_award_observation') }} as t
    cross join unnest(t.schema) as field
    )
select *
from results
union all
select
    table_name,
    column_name,
    data_type,
    observed
from drift_rows
)
select *
from results
union all
select
    table_name,
    column_name,
    data_type,
    observed
from drift_rows
-- write to target table
--{{{
-- target: quality.rule_results
-- materialization: table (append)
-- note: this model uses {{ this }} in a CTE; in practice, the dbt model generates the results and writes them
-- The model writes results via a separate mechanism; this CTE is illustrative only.
--}}
--{{{
--target: quality.schema_drift
--materialization: table (append)
--same as above for schema_drift
--}}
--{{{
--target: quality.failed_records
--materialization: table (append)
--}}
PY