SELECT unique_key, created_date, closed_date, complaint_type, agency, borough,
    status, open_data_channel_type, quality_rule_ids, quarantine_reason
FROM {{ ref('checked_requests') }} WHERE len(quality_rule_ids) > 0
ORDER BY unique_key, created_date, closed_date
