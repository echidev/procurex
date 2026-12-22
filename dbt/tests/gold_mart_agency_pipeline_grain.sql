select
    agency_key,
    naics_code,
    reporting_period,
    count(*) as row_count
from {{ ref('mart_agency_pipeline') }}
group by 1, 2, 3
having count(*) > 1
