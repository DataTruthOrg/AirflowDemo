{{ config(materialized='table') }}

WITH growth_aggregates AS (
    SELECT
        vegetable_type_id,
        vegetable_common_name,
        AVG(height_growth_rate_cm_per_day) as avg_height_growth_rate,
        AVG(leaf_growth_rate_per_day) as avg_leaf_growth_rate,
        COUNT(DISTINCT crop_id) as total_crops,
        COUNT(DISTINCT field_id) as fields_grown_in,
        COUNT(DISTINCT section_id) as sections_grown_in
    FROM {{ ref('silver_growth_metrics') }}
    WHERE height_growth_rate_cm_per_day IS NOT NULL
    GROUP BY vegetable_type_id, vegetable_common_name
),
harvest_aggregates AS (
    SELECT
        hd.vegetable_type_id,
        hd.vegetable_common_name,
        SUM(hd.quantity_kg) as total_quantity_kg,
        AVG(hd.quality_rating) as avg_quality_rating,
        COUNT(*) as harvest_count,
        AVG(hd.days_to_harvest) as avg_days_to_harvest,
        MIN(hd.days_to_harvest) as min_days_to_harvest,
        MAX(hd.days_to_harvest) as max_days_to_harvest
    FROM {{ ref('silver_harvest_details') }} hd
    GROUP BY hd.vegetable_type_id, hd.vegetable_common_name
),
financial_metrics AS (
    SELECT
        ha.vegetable_type_id,
        ha.total_quantity_kg,
        vp.price_per_kg,
        hc.cost_per_kg,
        ha.total_quantity_kg * vp.price_per_kg as gross_revenue,
        ha.total_quantity_kg * hc.cost_per_kg as operational_expenses,
        (ha.total_quantity_kg * vp.price_per_kg) - (ha.total_quantity_kg * hc.cost_per_kg) as net_economic_yield
    FROM harvest_aggregates ha
    LEFT JOIN {{ ref('vegetable_prices') }} vp ON ha.vegetable_type_id = vp.vegetable_type_id
    LEFT JOIN {{ ref('harvest_costs') }} hc ON ha.vegetable_type_id = hc.vegetable_type_id
)
SELECT
    COALESCE(ha.vegetable_type_id, ga.vegetable_type_id) as vegetable_type_id,
    COALESCE(ha.vegetable_common_name, ga.vegetable_common_name) as vegetable_common_name,
    COALESCE(ga.avg_height_growth_rate, 0) as avg_height_growth_rate,
    COALESCE(ga.avg_leaf_growth_rate, 0) as avg_leaf_growth_rate,
    COALESCE(ga.total_crops, 0) as total_crops,
    COALESCE(ga.fields_grown_in, 0) as fields_grown_in,
    COALESCE(ga.sections_grown_in, 0) as sections_grown_in,
    COALESCE(ha.total_quantity_kg, 0) as total_harvested_kg,
    COALESCE(ha.avg_quality_rating, 0) as avg_quality_rating,
    COALESCE(ha.harvest_count, 0) as harvest_count,
    COALESCE(ha.avg_days_to_harvest, 0) as avg_days_to_harvest,
    COALESCE(ha.min_days_to_harvest, 0) as min_days_to_harvest,
    COALESCE(ha.max_days_to_harvest, 0) as max_days_to_harvest,
    COALESCE(fm.price_per_kg, 0) as price_per_kg,
    COALESCE(fm.cost_per_kg, 0) as cost_per_kg,
    COALESCE(fm.gross_revenue, 0) as gross_revenue,
    COALESCE(fm.operational_expenses, 0) as operational_expenses,
    COALESCE(fm.net_economic_yield, 0) as net_economic_yield,
    CASE
        WHEN COALESCE(fm.gross_revenue, 0) > 0
        THEN (COALESCE(fm.net_economic_yield, 0) / fm.gross_revenue) * 100
        ELSE 0
    END as profit_margin_pct
FROM harvest_aggregates ha
FULL OUTER JOIN growth_aggregates ga ON ha.vegetable_type_id = ga.vegetable_type_id
LEFT JOIN financial_metrics fm ON COALESCE(ha.vegetable_type_id, ga.vegetable_type_id) = fm.vegetable_type_id
