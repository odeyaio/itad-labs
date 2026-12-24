{{ config(materialized='view') }}

SELECT *,
    nullif(trim(unique_key), '') AS request_key,
    try_cast(nullif(trim(created_date), '') AS TIMESTAMP) AS created_at,
    try_cast(nullif(trim(closed_date), '') AS TIMESTAMP) AS closed_at,
    nullif(trim(complaint_type), '') AS complaint_type_clean,
    nullif(trim(agency), '') AS agency_clean,
    count(*) OVER (PARTITION BY nullif(trim(unique_key), '')) AS key_count
FROM {{ source('nyc311_raw', 'service_requests_csv') }}
