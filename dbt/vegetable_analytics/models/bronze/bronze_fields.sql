{{ config(materialized='table') }}

SELECT
    id,
    name,
    location,
    total_area_sqm,
    created_at,
    CURRENT_TIMESTAMP as loaded_at
FROM {{ source('raw', 'fields') }}
