SELECT
    crop_id,
    height_growth_rate_cm_per_day,
    leaf_growth_rate_per_day
FROM {{ ref('silver_growth_metrics') }}
WHERE height_growth_rate_cm_per_day > 10
   OR height_growth_rate_cm_per_day < 0
   OR leaf_growth_rate_per_day > 5
   OR leaf_growth_rate_per_day < 0
