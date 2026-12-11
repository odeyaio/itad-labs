with counts as (
    select
        (select count(*) from {{ source('nyc311_raw', 'service_requests_csv') }}) as raw_rows,
        (select count(*) from {{ ref('staging') }}) as staging_rows,
        (select count(*) from {{ ref('quarantine') }}) as quarantine_rows
)

select *
from counts
where raw_rows <> staging_rows + quarantine_rows or staging_rows = 0
