from datetime import datetime, timedelta

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

DAG_CONFIG = {
    "dag_id": "vegetable_etl_pipeline",
    "default_args": DEFAULT_ARGS,
    "description": "Daily ETL pipeline for vegetable growth data",
    "schedule_interval": "@daily",
    "catchup": False,
    "tags": ["vegetables", "etl", "analytics"],
}

S3_SENSOR_CONFIG = {
    "timeout": 300,
    "poke_interval": 30,
    "mode": "poke",
}
