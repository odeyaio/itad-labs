SELECT
    agency,
    complaint_type,
    sum(request_count) AS requests_count,
    count(resolution_hours) AS known_duration_count,
    count(*) FILTER (WHERE closed_date IS NULL) AS missing_closed_date_count,
    median(resolution_hours) AS median_resolution_hours,
    100.0 * count(*) FILTER (WHERE closed_date IS NULL)
        / nullif(sum(request_count), 0) AS missing_closed_date_share_pct
FROM {{ ref('service_requests') }}
GROUP BY agency, complaint_type
ORDER BY agency, complaint_type
