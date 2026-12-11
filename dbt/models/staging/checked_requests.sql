{{ config(materialized='view') }}

SELECT *,
    complaint_type_clean IS NULL AS quality_missing_complaint_type,
    agency_clean IS NULL AS quality_missing_agency,
    list_filter([
        CASE WHEN request_key IS NULL OR NOT regexp_full_match(request_key, '[0-9]+')
            OR key_count > 1 THEN 'unique_request_key' END,
        CASE WHEN created_at IS NULL OR created_at < CAST('{{ var('period_start') }}' AS TIMESTAMP)
            OR created_at >= CAST('{{ var('period_end') }}' AS TIMESTAMP) THEN 'created_in_period' END,
        CASE WHEN nullif(trim(closed_date), '') IS NOT NULL AND created_at IS NOT NULL
            AND (closed_at IS NULL OR closed_at < created_at) THEN 'valid_closure_order' END
    ], rule_id -> rule_id IS NOT NULL) AS quality_rule_ids,
    concat_ws('; ',
        CASE WHEN request_key IS NULL OR NOT regexp_full_match(request_key, '[0-9]+')
            OR key_count > 1 THEN 'Пустой, нечисловой или повторяющийся ключ обращения' END,
        CASE WHEN created_at IS NULL OR created_at < CAST('{{ var('period_start') }}' AS TIMESTAMP)
            OR created_at >= CAST('{{ var('period_end') }}' AS TIMESTAMP)
            THEN 'Дата создания отсутствует, не распознана или вне периода' END,
        CASE WHEN nullif(trim(closed_date), '') IS NOT NULL AND created_at IS NOT NULL
            AND (closed_at IS NULL OR closed_at < created_at)
            THEN 'Дата закрытия не распознана или раньше создания' END
    ) AS quarantine_reason
FROM {{ ref('normalized_requests') }}
