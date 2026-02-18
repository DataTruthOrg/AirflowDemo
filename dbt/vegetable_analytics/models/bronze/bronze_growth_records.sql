{{ config(materialized='table') }}

SELECT
    id,
    crop_id,
    record_date,
    height_cm,
    leaf_count,
    phenological_stage,
    photo_url,
    CURRENT_TIMESTAMP as loaded_at
FROM {{ source('raw', 'growth_records') }}
