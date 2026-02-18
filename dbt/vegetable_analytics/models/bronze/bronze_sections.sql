{{ config(materialized='table') }}

SELECT
    id,
    field_id,
    code_name,
    soil_type,
    area_sqm,
    created_at,
    CURRENT_TIMESTAMP as loaded_at
FROM {{ source('raw', 'sections') }}
