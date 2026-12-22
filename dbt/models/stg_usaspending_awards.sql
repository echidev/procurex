{{--
model: stg_usaspending_awards
description: Parsed USAspending award observations.
depends: [bronze.usaspending_award_observation]
materialized: incremental
unique_key: award_id
--}}
with parsed as (
    select
        award_id,
        recipient_name,
        recipient_uei,
        awarding_agency,
        awarding_sub_agency,
        start_date,
        end_date,
        award_type,
        payload_hash,
        ingest_date,
        source,
        object_uri
    from {{ ref('bronze.usaspending_award_observation') }}
)
select *
from parsed
where award_id is not null
{% if is_incremental() %}
where ingest_date > (select max(ingest_date) from {{ this }})
{% endif %}
{% if is_incremental() %}
{{ apply_insert_strategy(
    incremental_strategy='delete+insert',
    unique_key='award_id'
) %}
{% endif %}
--
-- model: stg_usaspending_awards
-- Depends on: bronze.usaspending_award_observation
-- Materialization: incremental (delete+insert)
-- Unique key: award_id
-- Tests: not_null on award_id
-- Materialization: delete+insert ensures clean award records per run.
PY