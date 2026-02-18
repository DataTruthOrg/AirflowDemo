SELECT
    vegetable_type_id,
    vegetable_common_name,
    net_economic_yield
FROM {{ ref('gold_metrics_by_vegetable_type') }}
WHERE net_economic_yield < 0
