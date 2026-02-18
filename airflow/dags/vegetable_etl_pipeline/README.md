# Vegetable ETL Pipeline - DAG Structure

## 📁 Project Structure

```
vegetable_etl_pipeline/
├── __init__.py
├── config.py                    # DAG configuration and constants
├── operators/
│   ├── __init__.py
│   ├── data_loader.py          # Load parquet files to PostgreSQL
│   └── dbt_runner.py           # Execute DBT commands
├── sensors/
│   ├── __init__.py
│   └── s3_file_sensor.py       # Check for new files in S3/MinIO
└── utils/
    ├── __init__.py
    └── connections.py          # Database and S3 connection helpers
```

## 🎯 Separation of Concerns

### **config.py**
Centralizes all configuration:
- DAG default arguments
- Schedule and retry settings
- Sensor timeout configurations
- Environment-specific settings

### **operators/**
Contains all task execution logic:

**data_loader.py**
- Downloads Parquet files from S3/MinIO
- Parses and validates data
- Inserts records into PostgreSQL
- Returns statistics about loaded data

**dbt_runner.py**
- Executes DBT commands (seed, run, test)
- Manages environment variables for DBT
- Captures and logs DBT output
- Handles errors and returns exit codes

### **sensors/**
Contains all data availability checks:

**s3_file_sensor.py**
- Monitors S3/MinIO for new Parquet files
- Uses execution date to determine file path
- Pushes file key to XCom for downstream tasks
- Implements retry logic with configurable timeout

### **utils/**
Reusable helper functions:

**connections.py**
- `get_s3_client()`: Creates boto3 S3 client
- `get_db_connection()`: Creates psycopg2 connection
- `get_db_config()`: Returns database configuration dict
- Centralizes credential management

## 🔄 Data Flow

```
S3/MinIO Bucket
    ↓
[s3_file_sensor] → Detects new Parquet file
    ↓
[data_loader] → Downloads and loads to PostgreSQL
    ↓
[dbt_runner: seed] → Loads CSV seeds (prices, costs)
    ↓
[dbt_runner: run] → Executes Bronze → Silver → Gold transformations
    ↓
[dbt_runner: test] → Validates data quality
```

## 🧪 Testing

Each module can be tested independently:

```python
# Test sensor
from sensors.s3_file_sensor import check_new_file_in_s3
context = {'execution_date': datetime.now(), 'ti': mock_ti}
result = check_new_file_in_s3(**context)

# Test data loader
from operators.data_loader import load_parquet_to_postgres
result = load_parquet_to_postgres(**context)

# Test DBT runner
from operators.dbt_runner import run_dbt_command
run_dbt_command('test')
```

## 🔧 Environment Variables

All modules use environment variables for configuration:

**Database:**
- `POSTGRES_HOST`
- `POSTGRES_PORT`
- `POSTGRES_DB`
- `POSTGRES_USER`
- `POSTGRES_PASSWORD`
- `POSTGRES_SCHEMA`

**S3/MinIO:**
- `AWS_ACCESS_KEY_ID`
- `AWS_SECRET_ACCESS_KEY`
- `AWS_S3_ENDPOINT` (optional, for MinIO)
- `AWS_S3_BUCKET`
- `AWS_REGION`

## 📝 Adding New Tasks

### Add a new operator:

1. Create `operators/my_operator.py`:
```python
def my_custom_operation(**context):
    # Your logic here
    return result
```

2. Import in main DAG:
```python
from vegetable_etl_pipeline.operators.my_operator import my_custom_operation

my_task = PythonOperator(
    task_id='my_task',
    python_callable=my_custom_operation,
    dag=dag,
)
```

### Add a new sensor:

1. Create `sensors/my_sensor.py`:
```python
def check_my_condition(**context):
    # Check logic
    return True/False
```

2. Use in DAG:
```python
from vegetable_etl_pipeline.sensors.my_sensor import check_my_condition

my_sensor = PythonSensor(
    task_id='my_sensor',
    python_callable=check_my_condition,
    timeout=300,
    poke_interval=30,
    dag=dag,
)
```

## 🚀 Benefits of This Structure

1. **Maintainability**: Each module has a single responsibility
2. **Testability**: Functions can be unit tested in isolation
3. **Reusability**: Utilities and operators can be shared across DAGs
4. **Readability**: Clear separation makes code easier to understand
5. **Scalability**: Easy to add new features without modifying existing code
6. **Debugging**: Issues can be isolated to specific modules

## 📚 Best Practices

1. **Keep functions pure**: Avoid side effects when possible
2. **Use type hints**: Document function signatures
3. **Log extensively**: Use `print()` for Airflow task logs
4. **Handle errors**: Always use try/except for external calls
5. **Test locally**: Use pytest for unit tests
6. **Document changes**: Update this README when adding features

## 🔍 Debugging

View logs for specific modules:

```bash
# Airflow UI → DAG → Task → Logs

# Or via CLI:
docker compose exec airflow-webserver airflow tasks test \
    vegetable_etl_pipeline \
    dbt_run \
    2026-02-17
```

Check task output:
```bash
docker compose logs -f airflow-scheduler
docker compose logs -f airflow-webserver
```

## 📖 Related Documentation

- Main README: `../../README.md`
- Demo Guide: `../../DEMO.md`
- AWS Deployment: `../../README_AWS.md`
- DBT Models: `../../dbt/vegetable_analytics/README.md`
