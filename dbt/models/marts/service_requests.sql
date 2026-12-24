SELECT
    unique_key,
    created_date,
    closed_date,
    complaint_type,
    agency,
    1::INTEGER AS request_count,
    date_diff('microsecond', created_date, closed_date) / 3600000000.0
        AS resolution_hours,
    quality_missing_complaint_type,
    quality_missing_agency
FROM {{ ref('staging') }}
ORDER BY unique_key
