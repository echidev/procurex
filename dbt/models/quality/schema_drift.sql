{{ config(
    materialized='table',
    schema='quality',
    on_schema_change='append_new_columns',
    tags=['quality']
) }}

{#
    Schema drift report for Bronze and Silver tables.

    One row per (table_name, column_name, data_type) for tables owned by the
    transformation. A change in this report signals a source or model schema
    change that downstream consumers should review.
#}

with source_tables as (
    select 'bronze' as schema_name, 'sam_opportunity_observation' as table_name
    union all select 'bronze', 'usaspending_award_observation'
    union all select 'bronze', 'usaspending_transaction_observation'
    union all select 'silver', 'opportunity_snapshot'
    union all select 'silver', 'opportunity_snapshot_history'
    union all select 'silver', 'contract_transaction'
    union all select 'silver', 'contract_award'
    union all select 'silver', 'supplier_identity'
    union all select 'silver', 'supplier_name_alias'
    union all select 'silver', 'supplier_source'
    union all select 'silver', 'agency_identity'
    union all select 'silver', 'agency_source'
    union all select 'silver', 'procurement_opportunity_award_match'
),

columns as (
    select
        concat(c.table_catalog, '.', c.table_schema, '.', c.table_name) as table_name,
        c.column_name,
        c.data_type,
        cast(null as string) as raw_json_keys
    from {{ var('catalog') }}.information_schema.columns c
    inner join source_tables t
        on c.table_schema = t.schema_name
       and c.table_name = t.table_name
    where c.table_catalog = '{{ var("catalog") }}'
),

payload_keys as (
    select
        '{{ var("catalog") }}.bronze.sam_opportunity_observation' as table_name,
        concat('payload_key:', k) as column_name,
        'json_key' as data_type,
        k as raw_json_keys
    from {{ source('bronze', 'sam_opportunity_observation') }}
    lateral view explode(json_object_keys(payload_json)) keys as k
    where payload_json is not null

    union all

    select
        '{{ var("catalog") }}.bronze.usaspending_award_observation',
        concat('payload_key:', k),
        'json_key',
        k
    from {{ source('bronze', 'usaspending_award_observation') }}
    lateral view explode(json_object_keys(payload_json)) keys as k
    where payload_json is not null

    union all

    select
        '{{ var("catalog") }}.bronze.usaspending_transaction_observation',
        concat('payload_key:', k),
        'json_key',
        k
    from {{ source('bronze', 'usaspending_transaction_observation') }}
    lateral view explode(json_object_keys(payload_json)) keys as k
    where payload_json is not null
)

select
    table_name,
    column_name,
    data_type,
    raw_json_keys,
    current_timestamp() as captured_at
from columns

union all

select
    table_name,
    column_name,
    data_type,
    raw_json_keys,
    current_timestamp() as captured_at
from payload_keys
