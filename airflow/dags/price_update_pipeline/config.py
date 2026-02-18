from datetime import datetime, timedelta

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

DAG_CONFIG = {
    "dag_id": "price_update_pipeline",
    "default_args": DEFAULT_ARGS,
    "description": "Monthly update of vegetable prices and harvest costs",
    "schedule_interval": "@monthly",
    "catchup": False,
    "tags": ["prices", "costs", "monthly"],
}

PRICE_VARIATION_PERCENT = 0.15
COST_VARIATION_PERCENT = 0.10
