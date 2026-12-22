{{ config(
    materialized='table',
    schema='gold',
    on_schema_change='append_new_columns',
    tags=['gold']
) }}

{#
    Gold ledger: contract modification chronology, one row per
    transaction_fingerprint.

    Cumulative amount is partitioned by generated_internal_id (validated stable
    award key) and uses transaction action amounts only; it is not an award
    total or outlay.
#}

select
    f.generated_internal_id,
    f.award_id,
    f.transaction_fingerprint,
    f.modification_number,
    f.action_date,
    f.transaction_amount,
    sum(f.transaction_amount) over (
        partition by f.generated_internal_id
        order by f.action_date asc nulls last, f.modification_number asc nulls last, f.transaction_fingerprint asc
        rows between unbounded preceding and current row
    ) as cumulative_net_transaction_amount,
    f.supplier_key,
    s.supplier_name,
    s.supplier_uei,
    f.agency_key,
    a.top_tier_agency_name
from {{ ref('fact_contract_transaction') }} as f
left join {{ ref('dim_supplier') }} as s
    on f.supplier_key = s.supplier_key
left join {{ ref('dim_agency') }} as a
    on f.agency_key = a.agency_key
where f.generated_internal_id is not null
