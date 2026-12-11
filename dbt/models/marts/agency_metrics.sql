WITH grouped AS (
    SELECT
        agency,
        sum(request_count) AS requests_count,
        count(resolution_hours) AS closed_count,
        count(*) FILTER (WHERE closed_date IS NULL) AS unclosed_count,
        median(resolution_hours) AS median_resolution_hours,
        100.0 * count(*) FILTER (WHERE closed_date IS NULL)
            / nullif(sum(request_count), 0) AS unclosed_share_pct
    FROM {{ ref('service_requests') }}
    GROUP BY agency
)
SELECT
    *,
    100.0 * requests_count
        / nullif(sum(requests_count) OVER (), 0) AS share_of_requests_pct
FROM grouped
ORDER BY agency
