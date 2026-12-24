select unique_key
from {{ ref('service_requests') }}
where (closed_date is null) <> (resolution_hours is null)
   or resolution_hours < 0
   or request_count is distinct from 1
   or resolution_hours is distinct from
       date_diff('microsecond', created_date, closed_date) / 3600000000.0
