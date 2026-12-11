SELECT
    agency,
    complaint_type,
    resolution_hours
FROM {{ ref('service_requests') }}
WHERE resolution_hours IS NOT NULL
ORDER BY agency, complaint_type, resolution_hours
