{{ config(materialized='table') }}

WITH growth_aggregates AS (
    SELECT
        section_id,
        section_code,
        field_id,
        field_name,
        vegetable_type_id,
        vegetable_common_name,
        AVG(height_growth_rate_cm_per_day) as avg_height_growth_rate,
        AVG(leaf_growth_rate_per_day) as avg_leaf_growth_rate,
        COUNT(DISTINCT crop_id) as total_crops
    FROM {{ ref('silver_growth_metrics') }}
    WHERE height_growth_rate_cm_per_day IS NOT NULL
    GROUP BY section_id, section_code, field_id, field_name, vegetable_type_id, vegetable_common_name
),
harvest_aggregates AS (
    SELECT
        hd.section_id,
        hd.section_code,
        hd.field_id,
        hd.field_name,
        hd.vegetable_type_id,
        hd.vegetable_common_name,
        SUM(hd.quantity_kg) as total_quantity_kg,
        AVG(hd.quality_rating) as avg_quality_rating,
        COUNT(*) as harvest_count,
        AVG(hd.days_to_harvest) as avg_days_to_harvest
    FROM {{ ref('silver_harvest_details') }} hd
    GROUP BY hd.section_id, hd.section_code, hd.field_id, hd.field_name, hd.vegetable_type_id, hd.vegetable_common_name
),
financial_metrics AS (
    SELECT
        ha.section_id,
        ha.vegetable_type_id,
        ha.total_quantity_kg,
        ha.total_quantity_kg * vp.price_per_kg as gross_revenue,
        ha.total_quantity_kg * hc.cost_per_kg as operational_expenses,
        (ha.total_quantity_kg * vp.price_per_kg) - (ha.total_quantity_kg * hc.cost_per_kg) as net_economic_yield
    FROM harvest_aggregates ha
    LEFT JOIN {{ ref('vegetable_prices') }} vp ON ha.vegetable_type_id = vp.vegetable_type_id
    LEFT JOIN {{ ref('harvest_costs') }} hc ON ha.vegetable_type_id = hc.vegetable_type_id
)
SELECT
    COALESCE(ha.section_id, ga.section_id) as section_id,
    COALESCE(ha.section_code, ga.section_code) as section_code,
    COALESCE(ha.field_id, ga.field_id) as field_id,
    COALESCE(ha.field_name, ga.field_name) as field_name,
    COALESCE(ha.vegetable_type_id, ga.vegetable_type_id) as vegetable_type_id,
    COALESCE(ha.vegetable_common_name, ga.vegetable_common_name) as vegetable_common_name,
    COALESCE(ga.avg_height_growth_rate, 0) as avg_height_growth_rate,
    COALESCE(ga.avg_leaf_growth_rate, 0) as avg_leaf_growth_rate,
    COALESCE(ga.total_crops, 0) as total_crops,
    COALESCE(ha.total_quantity_kg, 0) as total_harvested_kg,
    COALESCE(ha.avg_quality_rating, 0) as avg_quality_rating,
    COALESCE(ha.harvest_count, 0) as harvest_count,
    COALESCE(ha.avg_days_to_harvest, 0) as avg_days_to_harvest,
    COALESCE(fm.gross_revenue, 0) as gross_revenue,
    COALESCE(fm.operational_expenses, 0) as operational_expenses,
    COALESCE(fm.net_economic_yield, 0) as net_economic_yield,
    CASE
        WHEN COALESCE(fm.gross_revenue, 0) > 0
        THEN (COALESCE(fm.net_economic_yield, 0) / fm.gross_revenue) * 100
        ELSE 0
    END as profit_margin_pct
FROM harvest_aggregates ha
FULL OUTER JOIN growth_aggregates ga ON ha.section_id = ga.section_id AND ha.vegetable_type_id = ga.vegetable_type_id
LEFT JOIN financial_metrics fm ON COALESCE(ha.section_id, ga.section_id) = fm.section_id AND COALESCE(ha.vegetable_type_id, ga.vegetable_type_id) = fm.vegetable_type_id
