SELECT request_key AS unique_key, created_at AS created_date, closed_at AS closed_date,
    complaint_type_clean AS complaint_type, agency_clean AS agency,
    nullif(trim(borough), '') AS borough,
    nullif(trim(status), '') AS status,
    nullif(trim(open_data_channel_type), '') AS open_data_channel_type,
    quality_missing_complaint_type, quality_missing_agency
FROM {{ ref('checked_requests') }} WHERE len(quality_rule_ids) = 0
ORDER BY unique_key, created_date, closed_date
