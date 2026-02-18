{{ config(materialized='table') }}

SELECT
    id,
    section_id,
    vegetable_type_id,
    planting_date,
    status,
    created_at,
    CURRENT_TIMESTAMP as loaded_at
FROM {{ source('raw', 'crops') }}
