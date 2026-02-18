{{ config(materialized='table') }}

SELECT
    c.id as crop_id,
    c.section_id,
    c.vegetable_type_id,
    c.planting_date::date as planting_date,
    c.status,
    s.field_id,
    s.code_name as section_code,
    s.soil_type,
    s.area_sqm as section_area_sqm,
    f.name as field_name,
    f.location as field_location,
    f.total_area_sqm as field_total_area_sqm,
    vt.common_name as vegetable_common_name,
    vt.scientific_name as vegetable_scientific_name,
    vt.variety as vegetable_variety,
    vt.estimated_days_to_harvest
FROM {{ ref('bronze_crops') }} c
INNER JOIN {{ ref('bronze_sections') }} s ON c.section_id = s.id
INNER JOIN {{ ref('bronze_fields') }} f ON s.field_id = f.id
INNER JOIN {{ ref('bronze_vegetable_types') }} vt ON c.vegetable_type_id = vt.id
