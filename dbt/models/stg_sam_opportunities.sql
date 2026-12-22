{{--
model: stg_sam_opportunities
description: Parsed SAM opportunities from raw payloads (observation-level).
depends: [bronze.sam_opportunity_observation]
materialized: incremental
unique_key: notice_id
--}}
with parsed as (
    select
        notice_id,
        observed_at,
        payload_hash,
        solicitation_number,
        title,
        notice_type,
        posted_date,
        response_deadline,
        archive_date,
        active,
        naics_code,
        classification_code,
        award_number,
        award_date,
        award_amount,
        awardee_uei,
        awardee_name,
        agency_path,
        source,
        ingest_date,
        object_uri
    from {{ ref('bronze_sam_opportunity_observation') }}
)
select *
from parsed
where notice_id is not null
{% if is_incremental() %}
where ingest_date > (select max(ingest_date) from {{ this }})
{% endif %}
{% if is_incremental() %}
{{ apply_insert_strategy(
    incremental_strategy='delete+insert',
    unique_key='notice_id'
) %}
{% endif %}
-- dbt generates its own final select; keep model clean
{% endmaterialized %}
--
-- Model: stg_sam_opportunities
-- Depends on: bronze.sam_opportunity_observation
-- Materialization: incremental (delete+insert on notice_id)
-- Unique key: notice_id
-- Tests: not_null on notice_id, accepted_range on naics_code (6 digits)
-- Materialization strategy: delete+insert ensures clean snapshot per run; incremental mode uses unique_key to deduplicate notices ingested in prior runs.
PY