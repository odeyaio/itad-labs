with grouped as (
    select sum(requests_count) as total, sum(share_of_requests_pct) as share_pct
    from {{ ref('agency_metrics') }}
), by_complaint as (
    select sum(requests_count) as total, sum(closed_count) as closed_count
    from {{ ref('agency_complaint_metrics') }}
), distribution as (
    select count(*) as closed_count, median(resolution_hours) as median_hours
    from {{ ref('resolution_distribution') }}
)
select overall.requests_count
from {{ ref('overall_metrics') }} as overall
cross join grouped
cross join by_complaint
cross join distribution
where grouped.total is distinct from overall.requests_count
   or by_complaint.total is distinct from overall.requests_count
   or by_complaint.closed_count is distinct from overall.closed_count
   or distribution.closed_count <> overall.closed_count
   or distribution.median_hours is distinct from overall.median_resolution_hours
   or grouped.share_pct is null
   or abs(grouped.share_pct - 100) > 0.000001
