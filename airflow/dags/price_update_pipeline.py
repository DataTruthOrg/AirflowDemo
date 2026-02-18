from airflow.operators.python import PythonOperator
from price_update_pipeline.config import (
    COST_VARIATION_PERCENT,
    DAG_CONFIG,
    PRICE_VARIATION_PERCENT,
)
from price_update_pipeline.operators.csv_updater import (
    update_harvest_costs,
    update_vegetable_prices,
)
from vegetable_etl_pipeline.operators.dbt_runner import run_dbt_command

from airflow import DAG

dag = DAG(**DAG_CONFIG)

update_prices_task = PythonOperator(
    task_id="update_vegetable_prices",
    python_callable=update_vegetable_prices,
    op_kwargs={"variation_percent": PRICE_VARIATION_PERCENT},
    dag=dag,
)

update_costs_task = PythonOperator(
    task_id="update_harvest_costs",
    python_callable=update_harvest_costs,
    op_kwargs={"variation_percent": COST_VARIATION_PERCENT},
    dag=dag,
)

reload_pricing_data_task = PythonOperator(
    task_id="reload_pricing_data",
    python_callable=run_dbt_command,
    op_kwargs={"command": "seed --select vegetable_prices harvest_costs"},
    dag=dag,
)

recalculate_gold_metrics_task = PythonOperator(
    task_id="recalculate_gold_metrics",
    python_callable=run_dbt_command,
    op_kwargs={"command": "run --select gold_metrics_by_vegetable_type"},
    dag=dag,
)

validate_pricing_data_task = PythonOperator(
    task_id="validate_pricing_data",
    python_callable=run_dbt_command,
    op_kwargs={"command": "test --select vegetable_prices harvest_costs"},
    dag=dag,
)

(
    [update_prices_task, update_costs_task]
    >> reload_pricing_data_task
    >> recalculate_gold_metrics_task
    >> validate_pricing_data_task
)
