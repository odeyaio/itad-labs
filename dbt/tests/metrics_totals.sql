with grouped as (
    select sum(requests_count) as total, sum(share_of_requests_pct) as share_pct,
           sum(missing_closed_date_count) as missing_dates
    from {{ ref('agency_metrics') }}
), by_complaint as (
    select sum(requests_count) as total, sum(known_duration_count) as known_duration_count,
           sum(missing_closed_date_count) as missing_dates
    from {{ ref('agency_complaint_metrics') }}
), distribution as (
    select count(*) as known_duration_count, median(resolution_hours) as median_hours
    from {{ ref('resolution_distribution') }}
)
select overall.requests_count
from {{ ref('overall_metrics') }} as overall
cross join grouped
cross join by_complaint
cross join distribution
where grouped.total is distinct from overall.requests_count
   or by_complaint.total is distinct from overall.requests_count
   or grouped.missing_dates is distinct from overall.missing_closed_date_count
   or by_complaint.missing_dates is distinct from overall.missing_closed_date_count
   or overall.missing_closed_date_count is distinct from
       overall.requests_count - distribution.known_duration_count
   or by_complaint.known_duration_count is distinct from overall.known_duration_count
   or distribution.known_duration_count <> overall.known_duration_count
   or distribution.median_hours is distinct from overall.median_resolution_hours
   or grouped.share_pct is null
   or abs(grouped.share_pct - 100) > 0.000001
