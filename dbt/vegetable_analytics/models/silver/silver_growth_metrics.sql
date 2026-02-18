{{ config(materialized='table') }}

WITH growth_with_prev AS (
    SELECT
        gr.id,
        gr.crop_id,
        gr.record_date,
        gr.height_cm,
        gr.leaf_count,
        gr.phenological_stage,
        gr.photo_url,
        LAG(gr.height_cm) OVER (PARTITION BY gr.crop_id ORDER BY gr.record_date) as prev_height_cm,
        LAG(gr.leaf_count) OVER (PARTITION BY gr.crop_id ORDER BY gr.record_date) as prev_leaf_count,
        LAG(gr.record_date) OVER (PARTITION BY gr.crop_id ORDER BY gr.record_date) as prev_record_date
    FROM {{ ref('bronze_growth_records') }} gr
),
growth_rates AS (
    SELECT
        id,
        crop_id,
        record_date,
        height_cm,
        leaf_count,
        phenological_stage,
        photo_url,
        CASE
            WHEN prev_height_cm IS NOT NULL AND prev_record_date IS NOT NULL
            THEN (height_cm - prev_height_cm) / NULLIF(EXTRACT(DAY FROM (record_date - prev_record_date)), 0)
            ELSE NULL
        END as height_growth_rate_cm_per_day,
        CASE
            WHEN prev_leaf_count IS NOT NULL AND prev_record_date IS NOT NULL
            THEN (leaf_count - prev_leaf_count) / NULLIF(EXTRACT(DAY FROM (record_date - prev_record_date)), 0)
            ELSE NULL
        END as leaf_growth_rate_per_day
    FROM growth_with_prev
)
SELECT
    gr.*,
    cd.section_id,
    cd.field_id,
    cd.vegetable_type_id,
    cd.vegetable_common_name,
    cd.field_name,
    cd.section_code
FROM growth_rates gr
INNER JOIN {{ ref('silver_crop_details') }} cd ON gr.crop_id = cd.crop_id
