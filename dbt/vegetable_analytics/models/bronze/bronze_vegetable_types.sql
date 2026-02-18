{{ config(materialized='table') }}

SELECT
    id,
    common_name,
    scientific_name,
    variety,
    estimated_days_to_harvest,
    created_at,
    CURRENT_TIMESTAMP as loaded_at
FROM {{ source('raw', 'vegetable_types') }}
