{{ config(materialized='table') }}

SELECT
    id,
    crop_id,
    harvest_date,
    quantity_kg,
    quality_rating,
    created_at,
    CURRENT_TIMESTAMP as loaded_at
FROM {{ source('raw', 'harvests') }}
