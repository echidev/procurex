{{ config(
    materialized='table',
    schema='quality',
    on_schema_change='append_new_columns',
    tags=['quality']
) }}

{#
    Quality rule results per TDD Section 11.

    One row per check with passed flag, observed value, threshold, and failed
    record count. This is a full-refresh table so the latest run replaces
    prior results.
#}

with checks as (

    select
        'noticeId_non_null' as check_id,
        'bronze.sam_opportunity_observation' as table_name,
        'critical' as severity,
        count(*) = 0 as passed,
        cast(count(*) as string) as observed_value,
        '0' as threshold,
        cast(count(*) as bigint) as failed_record_count
    from {{ source('bronze', 'sam_opportunity_observation') }}
    where notice_id is null or trim(notice_id) = ''

    union all

    select
        'noticeid_unique_in_snapshot',
        'silver.opportunity_snapshot',
        'critical',
        count(*) = 0,
        cast(count(*) as string),
        '0',
        cast(count(*) as bigint)
    from (
        select notice_id
        from {{ ref('opportunity_snapshot') }}
        group by notice_id
        having count(*) > 1
    ) dupes

    union all

    select
        'award_id_non_null',
        'bronze.usaspending_transaction_observation',
        'critical',
        count(*) = 0,
        cast(count(*) as string),
        '0',
        cast(count(*) as bigint)
    from {{ source('bronze', 'usaspending_transaction_observation') }}
    where award_id is null or trim(award_id) = ''

    union all

    select
        'fingerprint_present',
        'bronze.usaspending_transaction_observation',
        'critical',
        count(*) = 0,
        cast(count(*) as string),
        '0',
        cast(count(*) as bigint)
    from {{ source('bronze', 'usaspending_transaction_observation') }}
    where row_fingerprint is null or trim(row_fingerprint) = ''

    union all

    select
        'transaction_fingerprint_unique',
        'silver.contract_transaction',
        'critical',
        count(*) = 0,
        cast(count(*) as string),
        '0',
        cast(count(*) as bigint)
    from (
        select transaction_fingerprint
        from {{ ref('contract_transaction') }}
        group by transaction_fingerprint
        having count(*) > 1
    ) dupes

    union all

    select
        'generated_internal_id_unique_in_award',
        'silver.contract_award',
        'critical',
        count(*) = 0,
        cast(count(*) as string),
        '0',
        cast(count(*) as bigint)
    from (
        select generated_internal_id
        from {{ ref('contract_award') }}
        group by generated_internal_id
        having count(*) > 1
    ) dupes

    union all

    select
        'uei_format_valid',
        'silver.contract_transaction',
        'medium',
        count(*) = 0,
        cast(count(*) as string),
        '0',
        cast(count(*) as bigint)
    from {{ ref('contract_transaction') }}
    where recipient_uei is not null
      and recipient_uei <> ''
      and recipient_uei not rlike '^[A-Z0-9]{12}$'

    union all

    select
        'naics_atomic_code',
        'silver.contract_transaction',
        'medium',
        count(*) = 0,
        cast(count(*) as string),
        '0',
        cast(count(*) as bigint)
    from {{ ref('contract_transaction') }}
    where naics_code is not null
      and naics_code <> ''
      and naics_code not rlike '^[0-9]{2,6}$'

    union all

    select
        'page_count_reconcile',
        'ops.bronze_reconciliation',
        'critical',
        count(*) = 0,
        cast(count(*) as string),
        '0',
        cast(count(*) as bigint)
    from {{ source('ops', 'bronze_reconciliation') }}
    where status <> 'match'

    union all

    select
        'match_records_present',
        'silver.procurement_opportunity_award_match',
        'high',
        case when count(*) > 0 then true else false end,
        cast(count(*) as string),
        '>0',
        0
    from {{ ref('procurement_opportunity_award_match') }}

    union all

    select
        'schema_drift_report_generated',
        'quality.schema_drift',
        'medium',
        count(*) = 0,
        cast(count(*) as string),
        '>0',
        0
    from {{ ref('schema_drift') }}

    union all

    select
        'quarantine_pages_visible',
        'bronze.ingestion_run_manifest',
        'high',
        case when sum(coalesce(pages_quarantined, 0)) = 0 then true else false end,
        cast(sum(coalesce(pages_quarantined, 0)) as string),
        '=0',
        0
    from {{ source('bronze', 'ingestion_run_manifest') }}

    union all

    select
        'gold_fact_transaction_supplier_orphan',
        'gold.fact_contract_transaction',
        'high',
        count(*) = 0,
        cast(count(*) as string),
        '0',
        cast(count(*) as bigint)
    from {{ ref('fact_contract_transaction') }} as f
    left join {{ ref('dim_supplier') }} as d
        on f.supplier_key = d.supplier_key
    where f.supplier_key is not null
      and d.supplier_key is null

    union all

    select
        'gold_fact_transaction_agency_orphan',
        'gold.fact_contract_transaction',
        'high',
        count(*) = 0,
        cast(count(*) as string),
        '0',
        cast(count(*) as bigint)
    from {{ ref('fact_contract_transaction') }} as f
    left join {{ ref('dim_agency') }} as d
        on f.agency_key = d.agency_key
    where f.agency_key is not null
      and d.agency_key is null

    union all

    select
        'gold_bridge_notice_orphan',
        'gold.bridge_opportunity_award_match',
        'high',
        count(*) = 0,
        cast(count(*) as string),
        '0',
        cast(count(*) as bigint)
    from {{ ref('bridge_opportunity_award_match') }} as b
    left join {{ ref('fact_opportunity_snapshot') }} as f
        on b.notice_id = f.notice_id
    where f.notice_id is null

    union all

    select
        'gold_contract_transaction_count_parity',
        'gold.fact_contract_transaction',
        'critical',
        abs(
            (select count(*) from {{ ref('fact_contract_transaction') }})
            - (select count(*) from {{ ref('contract_transaction') }} where award_id is not null)
        ) = 0,
        cast(abs(
            (select count(*) from {{ ref('fact_contract_transaction') }})
            - (select count(*) from {{ ref('contract_transaction') }} where award_id is not null)
        ) as string),
        '0',
        cast(abs(
            (select count(*) from {{ ref('fact_contract_transaction') }})
            - (select count(*) from {{ ref('contract_transaction') }} where award_id is not null)
        ) as bigint)

    union all

    select
        'gold_supplier_360_supplier_parity',
        'gold.mart_supplier_360',
        'high',
        abs(
            (select count(*) from {{ ref('mart_supplier_360') }})
            - (select count(*) from {{ ref('dim_supplier') }})
        ) = 0,
        cast(abs(
            (select count(*) from {{ ref('mart_supplier_360') }})
            - (select count(*) from {{ ref('dim_supplier') }})
        ) as string),
        '0',
        cast(abs(
            (select count(*) from {{ ref('mart_supplier_360') }})
            - (select count(*) from {{ ref('dim_supplier') }})
        ) as bigint)

    union all

    {#
        Award-observation coverage gap (known, documented):
        award raw pages were ingested only for ingest_date 2026-12-11,
        2026-12-12, and 2026-12-19, while transactions were ingested for
        2026-12-11..2026-12-14. Transaction award_ids from windows without a
        matching award ingest can never be observed, so this check remains a
        visible high-severity failure until awards are re-ingested for those
        windows. It is intentionally NOT suppressed by date filter.
        Downstream, gold.dim_award exposes generated_internal_id as nullable
        enrichment rather than a mandatory foreign key.
    #}
    select
        'usaspending_award_missing_from_award_obs',
        'bronze.usaspending_award_observation',
        'high',
        count(*) = 0,
        cast(count(*) as string),
        '0',
        cast(count(*) as bigint)
    from (
        select distinct tx.award_id
        from {{ source('bronze', 'usaspending_transaction_observation') }} tx
        left join {{ source('bronze', 'usaspending_award_observation') }} ao
            on tx.award_id = ao.award_id
        where tx.award_id is not null and trim(tx.award_id) <> ''
          and ao.award_id is null
    ) missing

    union all

    {#
        generated_internal_id format variation (medium): the award_id exists in
        award observations, but the transaction's generated_internal_id differs
        from the award payload's value (different IDV/order context in source).
        This is a source-data inconsistency, not missing records, hence medium.
    #}
    select
        'usaspending_tx_award_gen_id_missing_from_award_obs',
        'bronze.usaspending_award_observation',
        'medium',
        count(*) = 0,
        cast(count(*) as string),
        '0',
        cast(count(*) as bigint)
    from (
        select distinct tx.generated_internal_id
        from {{ source('bronze', 'usaspending_transaction_observation') }} tx
        left join {{ source('bronze', 'usaspending_award_observation') }} ao
            on tx.award_id = ao.award_id
           and get_json_object(ao.payload_json, '$.generated_internal_id') = tx.generated_internal_id
        left join {{ source('bronze', 'usaspending_award_observation') }} any_ao
            on tx.award_id = any_ao.award_id
        where tx.generated_internal_id is not null and trim(tx.generated_internal_id) <> ''
          and tx.award_id is not null and trim(tx.award_id) <> ''
          and any_ao.award_id is not null
          and ao.award_id is null
    ) missing

    union all

    select
        'manifest_observability_core_fields',
        'bronze.ingestion_run_manifest',
        'high',
        count(*) = 0,
        cast(count(*) as string),
        '0',
        cast(count(*) as bigint)
    from {{ source('bronze', 'ingestion_run_manifest') }}
    where run_id is not null
      and (
        coalesce(
          try_cast(get_json_object(manifest_json, '$.requested_from') as string),
          try_cast(cast(requested_from as string) as string)
        ) is null
        or coalesce(
          try_cast(get_json_object(manifest_json, '$.requested_to') as string),
          try_cast(cast(requested_to as string) as string)
        ) is null
        or coalesce(
          try_cast(get_json_object(manifest_json, '$.bytes_written') as bigint),
          try_cast(cast(bytes_written as string) as bigint)
        ) is null
      )

    union all

    select
        'manifest_quarantine_fields_present',
        'bronze.ingestion_run_manifest',
        'medium',
        count(*) = 0,
        cast(count(*) as string),
        '0',
        cast(count(*) as bigint)
    from {{ source('bronze', 'ingestion_run_manifest') }}
    where run_id is not null
      and (
        coalesce(
          try_cast(get_json_object(manifest_json, '$.records_accepted') as bigint),
          try_cast(cast(records_accepted as string) as bigint)
        ) is null
        or coalesce(
          try_cast(get_json_object(manifest_json, '$.records_quarantined') as bigint),
          try_cast(cast(records_quarantined as string) as bigint)
        ) is null
        or coalesce(
          try_cast(get_json_object(manifest_json, '$.pages_quarantined') as bigint),
          try_cast(cast(pages_quarantined as string) as bigint)
        ) is null
      )

    union all

    select
        'unknown_payload_keys_reported',
        'quality.schema_drift',
        'medium',
        true,
        cast(sum(case when data_type = 'json_key' then 1 else 0 end) as string),
        'informational',
        0
    from {{ ref('schema_drift') }}

)

select
    check_id,
    table_name,
    severity,
    passed,
    observed_value,
    threshold,
    failed_record_count,
    current_timestamp() as checked_at,
    current_date() as run_date
from checks
