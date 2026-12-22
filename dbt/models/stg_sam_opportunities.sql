{#
model: stg_sam_opportunities
description: Parsed SAM opportunities from raw payloads (observation-level).
depends: [bronze.sam_opportunity_observation]
materialized: incremental
unique_key: notice_id
#}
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
    from {{ source('bronze', 'sam_opportunity_observation') }}
)
select *
from parsed
where notice_id is not null
{% if is_incremental() %}
where ingest_date > (select max(ingest_date) from {{ this }})
{% endif %}
