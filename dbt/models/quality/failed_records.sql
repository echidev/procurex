{{ config(
    materialized='table',
    schema='quality',
    on_schema_change='append_new_columns',
    tags=['quality']
) }}

{#
    Failed-record traceability summary derived from ``rule_results``.

    One row per failed check with its failed-record count. Informational checks
    with ``failed_record_count = 0`` are omitted.
#}

select
    check_id,
    table_name,
    severity,
    failed_record_count,
    observed_value,
    threshold,
    checked_at,
    run_date
from {{ ref('rule_results') }}
where failed_record_count > 0
