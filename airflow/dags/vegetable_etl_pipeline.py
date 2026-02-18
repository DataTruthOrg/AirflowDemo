from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor
from vegetable_etl_pipeline.config import DAG_CONFIG, S3_SENSOR_CONFIG
from vegetable_etl_pipeline.operators.data_loader import load_parquet_to_postgres
from vegetable_etl_pipeline.operators.dbt_runner import run_dbt_command
from vegetable_etl_pipeline.sensors.s3_file_sensor import check_new_file_in_s3

from airflow import DAG

dag = DAG(**DAG_CONFIG)

check_new_file_sensor = PythonSensor(
    task_id="check_new_file_sensor",
    python_callable=check_new_file_in_s3,
    **S3_SENSOR_CONFIG,
    dag=dag,
)

load_data_task = PythonOperator(
    task_id="load_parquet_to_postgres",
    python_callable=load_parquet_to_postgres,
    dag=dag,
)

load_reference_data_task = PythonOperator(
    task_id="load_reference_data",
    python_callable=lambda **context: run_dbt_command("seed", **context),
    dag=dag,
)

transform_bronze_to_silver_task = PythonOperator(
    task_id="transform_bronze_to_silver",
    python_callable=lambda **context: run_dbt_command("run", **context),
    dag=dag,
)

validate_data_quality_task = PythonOperator(
    task_id="validate_data_quality",
    python_callable=lambda **context: run_dbt_command("test", **context),
    dag=dag,
)

(
    check_new_file_sensor
    >> load_data_task
    >> load_reference_data_task
    >> transform_bronze_to_silver_task
    >> validate_data_quality_task
)
