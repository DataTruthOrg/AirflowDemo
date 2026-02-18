{{ config(materialized='table') }}

SELECT
    h.id as harvest_id,
    h.crop_id,
    h.harvest_date,
    h.quantity_kg,
    h.quality_rating,
    cd.section_id,
    cd.field_id,
    cd.vegetable_type_id,
    cd.vegetable_common_name,
    cd.vegetable_scientific_name,
    cd.vegetable_variety,
    cd.field_name,
    cd.field_location,
    cd.section_code,
    cd.soil_type,
    cd.planting_date,
    (h.harvest_date::date - cd.planting_date) as days_to_harvest
FROM {{ ref('bronze_harvests') }} h
INNER JOIN {{ ref('silver_crop_details') }} cd ON h.crop_id = cd.crop_id
