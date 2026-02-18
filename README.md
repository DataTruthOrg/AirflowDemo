# Vegetable Growth Analytics ETL Pipeline

Enterprise-grade ETL pipeline for analyzing vegetable growth metrics with financial analytics using **Medallion Architecture** (Bronze → Silver → Gold) and **OLTP/DWH separation**.

## 🌟 Features

- **OLTP/DWH Architecture**: Separate operational and analytical databases to prevent query saturation
- **Medallion Architecture**: Bronze (raw), Silver (cleansed), Gold (aggregated) layers in Data Warehouse
- **Two PostgreSQL instances**: OLTP for operations (port 5433), DWH for analytics (port 5434)
- **Daily Orchestration**: Automated data ingestion and replication from S3/MinIO via Apache Airflow
- **DBT Transformations**: SQL-based data modeling with built-in testing
- **Financial Analytics**: Revenue, expenses, and profit calculations per field/section/vegetable
- **Growth Metrics**: Height and leaf growth rates with phenological stage tracking
- **Cloud-Ready**: Environment variable-based configuration for seamless AWS deployment
- **Data Quality**: Comprehensive testing suite for data validation
- **Code Quality**: Pre-commit hooks with ruff, black, isort, mypy, bandit, gitleaks

## 🏗️ Architecture

```
┌──────────────────────┐
│   MinIO/S3           │  ← Parquet files with daily data
│   Parquet Files      │
└──────────┬───────────┘
           │
           ▼
┌──────────────────────┐
│   Airflow DAG        │  ← Orchestrator (runs daily)
│   - S3 Sensor        │
│   - Load Data        │
│   - Replicate Data   │
│   - Trigger DBT      │
└──────────┬───────────┘
           │
           ├─────────────────┐
           ▼                 ▼
┌─────────────────┐  ┌─────────────────────────────────┐
│  OLTP Database  │  │  Data Warehouse (DWH)           │
│  (postgres-db)  │  │  (postgres-dwh)                 │
│  Port: 5433     │  │  Port: 5434                     │
│                 │  │  ┌───────────────────────────┐  │
│  - Fields       │  │  │  🥉 Bronze (Raw Data)     │  │
│  - Crops        │──┼─▶│  - Replicated from OLTP   │  │
│  - Harvests     │  │  └───────────┬───────────────┘  │
│  - Growth       │  │              ▼                   │
│    Records      │  │  ┌───────────────────────────┐  │
│                 │  │  │  🥈 Silver (Clean/Joined) │  │
│  (Operational)  │  │  │  - DBT Transformations    │  │
│                 │  │  └───────────┬───────────────┘  │
│                 │  │              ▼                   │
│                 │  │  ┌───────────────────────────┐  │
│                 │  │  │  🥇 Gold (Metrics)        │  │
│                 │  │  │  - By Field               │  │
│                 │  │  │  - By Section             │  │
│                 │  │  │  - By Vegetable Type      │  │
│                 │  │  └───────────────────────────┘  │
└─────────────────┘  └─────────────────────────────────┘
```

**Key Benefits:**
- **OLTP handles operational workload**: Fast inserts without analytical query overhead
- **DWH handles analytical workload**: Heavy transformations without impacting operations
- **Data replication**: Automatic ETL pipeline replicates data from OLTP → DWH
- **Medallion layers in DWH**: Bronze (raw replica) → Silver (cleaned) → Gold (metrics)

## 🚀 Tech Stack

- **PostgreSQL 18.2**: Two instances (OLTP + DWH)
- **Apache Airflow 2.8.1**: Workflow orchestration
- **DBT 1.7.4**: Data transformations
- **MinIO/S3**: Object storage for Parquet files
- **Python 3.11**: Scripting and data generation
- **Docker Compose**: Local development environment

## 🧠 How It Works Under the Hood

### What is DBT (Data Build Tool)?

**DBT** is a SQL-first transformation framework that enables analytics engineers to transform data in their warehouse using simple `SELECT` statements. Think of it as "version control + testing + documentation for your SQL transformations."

**Key Concepts:**
- **Models**: SQL files that define transformations (each model = one SELECT statement = one table/view)
- **Materialization**: How DBT creates objects in the database (table, view, incremental)
- **Seeds**: CSV files loaded as tables (reference data like prices, costs)
- **Tests**: Data quality assertions (not null, unique, custom business rules)
- **Dependencies**: DBT automatically determines execution order using `ref()` function

**How DBT Works in This Project:**

```
1. DBT receives command: `dbt run`
2. Reads models/ directory SQL files
3. Analyzes dependencies via ref() calls
4. Builds DAG of transformations
5. Executes in order: Bronze → Silver → Gold
6. Each model runs as: CREATE TABLE AS SELECT...
7. Tests run to validate data quality
```

**File Structure:**
```
dbt/vegetable_analytics/
├── models/
│   ├── bronze/                       # Step 1: Raw data replication
│   │   └── bronze_crops.sql         # SELECT * FROM source_oltp
│   ├── silver/                       # Step 2: Cleaning & enrichment
│   │   └── silver_growth_metrics.sql # Window functions, JOINs
│   └── gold/                         # Step 3: Business metrics
│       └── gold_metrics_by_field.sql # Aggregations, KPIs
├── seeds/                            # Reference data
│   ├── vegetable_prices.csv
│   └── harvest_costs.csv
└── tests/                            # Data quality
    └── assert_positive_values.sql
```

**Example DBT Model (`silver_crop_details.sql`):**
```sql
{{ config(materialized='table') }}

SELECT
    c.id as crop_id,
    c.planting_date,
    vt.common_name as vegetable_common_name,
    s.code_name as section_code,
    f.name as field_name
FROM {{ ref('bronze_crops') }} c              -- ref() creates dependency
INNER JOIN {{ ref('bronze_vegetable_types') }} vt ON c.vegetable_type_id = vt.id
INNER JOIN {{ ref('bronze_sections') }} s ON c.section_id = s.id
INNER JOIN {{ ref('bronze_fields') }} f ON s.field_id = f.id
```

DBT automatically:
- Waits for `bronze_crops`, `bronze_vegetable_types`, `bronze_sections`, `bronze_fields` to complete
- Creates table `public_silver.silver_crop_details`
- Tracks lineage for documentation

---

### What is Apache Airflow?

**Airflow** is a workflow orchestration platform that schedules and monitors data pipelines as Directed Acyclic Graphs (DAGs). It's like a "cron on steroids" with a web UI, retry logic, and dependency management.

**Key Concepts:**
- **DAG**: A collection of tasks with dependencies (represented as a graph)
- **Task**: A single unit of work (Python function, bash command, sensor)
- **Operator**: Template for creating tasks (PythonOperator, BashOperator, custom)
- **Sensor**: Special task that waits for a condition (file exists, time reached)
- **Schedule**: When the DAG runs (cron expression or interval)

**How Airflow Works in This Project:**

```
1. Scheduler reads DAG files from /opt/airflow/dags/
2. Creates DAG runs based on schedule (daily @ midnight)
3. Executor spawns tasks when dependencies are met
4. Tasks run in order defined by >> operators
5. Metadata stored in postgres-airflow database
6. Web UI displays status at http://localhost:8080
```

**Main DAG (`vegetable_etl_pipeline.py`):**
```python
from airflow import DAG
from airflow.operators.python import PythonOperator

# DAG definition
with DAG(
    dag_id='vegetable_etl_pipeline',
    schedule='0 0 * * *',  # Daily at midnight
    catchup=False
) as dag:

    # Task 1: Wait for file in S3/MinIO
    wait_for_file = S3FileSensor(
        task_id='wait_for_new_data',
        bucket='vegetable-data',
        prefix='growth_records/{{ ds }}/'
    )

    # Task 2: Load Parquet to OLTP
    load_data = PythonOperator(
        task_id='load_to_oltp',
        python_callable=load_parquet_to_postgres
    )

    # Task 3: Replicate OLTP → DWH
    replicate_data = PythonOperator(
        task_id='replicate_to_dwh',
        python_callable=replicate_tables
    )

    # Task 4: Run DBT transformations
    transform_data = PythonOperator(
        task_id='transform_bronze_to_silver',
        python_callable=run_dbt_command,
        op_kwargs={'command': 'run'}
    )

    # Task 5: Run DBT tests
    validate_data = PythonOperator(
        task_id='validate_data_quality',
        python_callable=run_dbt_command,
        op_kwargs={'command': 'test'}
    )

    # Define execution order (dependencies)
    wait_for_file >> load_data >> replicate_data >> transform_data >> validate_data
```

**Task Dependencies Visualized:**
```
wait_for_file → load_to_oltp → replicate_to_dwh → transform_data → validate_data
     (sensor)     (load)         (copy)              (dbt run)      (dbt test)
```

**Directory Structure:**
```
airflow/dags/
├── common/
│   └── utils/
│       └── connections.py           # Reusable DB/S3 clients
├── vegetable_etl_pipeline/
│   ├── config.py                    # Configuration constants
│   ├── operators/
│   │   ├── data_loader.py          # Custom PythonOperator logic
│   │   └── dbt_runner.py           # DBT command wrapper
│   └── sensors/
│       └── s3_file_sensor.py       # Wait for S3 files
├── vegetable_etl_pipeline.py       # Main DAG definition
└── price_update_pipeline.py        # Monthly price updates
```

**Why Use Airflow?**
- **Scheduling**: Automatic daily runs without manual intervention
- **Monitoring**: Web UI shows success/failure of each task
- **Retries**: Automatically retry failed tasks (configurable)
- **Alerting**: Email/Slack notifications on failures
- **Idempotency**: Each DAG run is independent and can be re-run
- **Backfilling**: Can re-run historical data loads

**Airflow + DBT Integration:**
```python
# Airflow orchestrates when to run DBT
def run_dbt_command(command):
    subprocess.run([
        'dbt', command,
        '--profiles-dir', '/opt/dbt/vegetable_analytics',
        '--project-dir', '/opt/dbt/vegetable_analytics'
    ])

# Task in DAG
transform = PythonOperator(
    task_id='transform_data',
    python_callable=run_dbt_command,
    op_kwargs={'command': 'run'}
)
```

**Complete Flow:**
1. **Airflow Scheduler** triggers DAG at midnight
2. **S3 Sensor** waits for file `growth_records/2026-02-18/data.parquet`
3. **Data Loader** reads Parquet → inserts into OLTP `growth_records` table
4. **Replicator** copies all OLTP tables → DWH source tables
5. **DBT Runner** executes `dbt seed` (load CSVs) + `dbt run` (Bronze→Silver→Gold)
6. **DBT Tester** runs `dbt test` (validates data quality)
7. **Airflow Web UI** shows green checkmarks ✅ for all tasks

## 📁 Project Structure

```
DBTDemo/
├── airflow/
│   ├── dags/
│   │   ├── common/                          # Shared utilities
│   │   │   └── utils/
│   │   │       └── connections.py          # Reusable DB & S3 clients
│   │   ├── vegetable_etl_pipeline/         # Daily ETL DAG
│   │   │   ├── config.py
│   │   │   ├── operators/
│   │   │   │   ├── data_loader.py          # OLTP → DWH replication
│   │   │   │   └── dbt_runner.py
│   │   │   └── sensors/
│   │   │       └── s3_file_sensor.py
│   │   ├── price_update_pipeline/          # Monthly price updates
│   │   │   ├── config.py
│   │   │   └── operators/
│   │   │       └── csv_updater.py
│   │   ├── vegetable_etl_pipeline.py       # Main ETL DAG
│   │   └── price_update_pipeline.py        # Price update DAG
│   └── tests/                               # DAG unit tests
├── dbt/vegetable_analytics/
│   ├── models/
│   │   ├── bronze/             # Raw data layer (replicated from OLTP)
│   │   ├── silver/             # Cleansed and joined data
│   │   └── gold/               # Aggregated metrics
│   ├── seeds/                  # External CSV data (prices, costs)
│   └── tests/                  # Data quality tests
├── scripts/
│   └── generate_data.py        # Sample data generator
├── sql/
│   └── init.sql                # Database schema
├── docker/
│   └── airflow/
│       └── Dockerfile          # Custom Airflow image with DBT
├── compose.yaml                # Docker services (modern format)
├── pyproject.toml              # Dependencies with uv
├── .pre-commit-config.yaml     # Code quality automation
├── Makefile                    # Helper commands
└── README.md                   # This file
```

## ⚡ Quick Start

### Prerequisites
- Docker Desktop (or Docker Engine + Docker Compose)
- At least 8GB RAM allocated to Docker
- 10GB free disk space

### 🎯 One-Command Demo Setup

**If you're starting fresh** and want everything ready for a demo:

```bash
make demo
```

This single command will:
1. Start all services (Airflow, PostgreSQL OLTP & DWH, MinIO)
2. Wait for services to be ready (~40 seconds)
3. Generate sample data (fields, crops, growth records, harvests)
4. Load seed CSVs (vegetable prices and harvest costs)
5. Display access URLs and next steps

After `make demo` completes, you can:
- **Trigger the ETL pipeline**: `make trigger-pipeline`
- **Access Airflow UI**: http://localhost:8080 (admin/admin)
- **Access MinIO Console**: http://localhost:9001 (minioadmin/minioadmin)
- **Query the DWH**: `make psql-dwh`

---

### Manual Step-by-Step Setup

If you prefer to run commands individually:

#### 1. Start All Services

```bash
make up

# Or manually:
export AIRFLOW_UID=$(id -u)
docker compose up -d
```

This starts:
- **postgres-db** (OLTP) on port 5433
- **postgres-dwh** (DWH) on port 5434
- **postgres-airflow** (metadata) internally
- **Airflow Webserver** on port 8080
- **Airflow Scheduler**
- **MinIO** on ports 9000 (API) and 9001 (Console)

#### 2. Generate Sample Data

```bash
make generate-data

# Or manually:
docker compose exec airflow-webserver python /opt/scripts/generate_data.py
```

This script:
- Initializes OLTP with base data (fields, sections, vegetable types)
- Creates crops with random planting dates
- Generates growth records with realistic metrics
- Creates harvest events
- Generates Parquet file with today's data
- Uploads to MinIO at `growth_records/YYYY-MM-DD/`

#### 3. Load Seed Data

```bash
make load-seed-csvs

# Or manually:
docker compose exec airflow-webserver bash -c "cd /opt/dbt/vegetable_analytics && dbt seed --profiles-dir ."
```

#### 4. Trigger ETL Pipeline

```bash
make trigger-pipeline

# Or manually:
docker compose exec airflow-webserver airflow dags unpause vegetable_etl_pipeline
docker compose exec airflow-webserver airflow dags trigger vegetable_etl_pipeline
```

#### 5. Access Web Interfaces

- **Airflow UI**: http://localhost:8080 (admin/admin)
- **MinIO Console**: http://localhost:9001 (minioadmin/minioadmin)

#### 6. Query Results

```bash
# Connect to DWH (where analytics tables live)
docker compose exec postgres-dwh psql -U dwh_user -d analytics_dwh
```

```sql
-- Top performing vegetables by profit
SELECT
    vegetable_common_name,
    total_harvested_kg,
    ROUND(gross_revenue::numeric, 2) as revenue,
    ROUND(net_economic_yield::numeric, 2) as profit,
    ROUND(profit_margin_pct::numeric, 2) as margin_pct
FROM public_gold.gold_metrics_by_vegetable_type
WHERE total_harvested_kg > 0
ORDER BY net_economic_yield DESC;

-- Growth rates by field
SELECT
    field_name,
    vegetable_common_name,
    ROUND(avg_height_growth_rate::numeric, 2) as height_cm_per_day,
    total_crops
FROM public_gold.gold_metrics_by_field
ORDER BY avg_height_growth_rate DESC;

-- Verify OLTP/DWH separation
SELECT 'DWH - Source Tables' as layer, COUNT(*) FROM growth_records
UNION ALL
SELECT 'DWH - Bronze Layer', COUNT(*) FROM public_bronze.bronze_growth_records
UNION ALL
SELECT 'DWH - Silver Layer', COUNT(*) FROM public_silver.silver_growth_metrics
UNION ALL
SELECT 'DWH - Gold Layer', COUNT(*) FROM public_gold.gold_metrics_by_vegetable_type;

\q
```

```bash
# Connect to OLTP (operational database)
docker compose exec postgres-db psql -U veggie_user -d vegetables
```

```sql
-- Operational data only (no medallion layers)
SELECT COUNT(*) FROM growth_records;
SELECT COUNT(*) FROM harvests;
\q
```

## 📊 Data Model

### OLTP Database (postgres-db:5433)
Operational tables:
- `fields`: Agricultural fields
- `sections`: Field subdivisions
- `vegetable_types`: Vegetable catalog
- `crops`: Active and historical plantings
- `growth_records`: Daily growth measurements
- `harvests`: Harvest events

### DWH Database (postgres-dwh:5434)

#### Bronze Layer (Replicated Raw Data)
- `public_bronze.bronze_fields`, `bronze_sections`, `bronze_vegetable_types`
- `public_bronze.bronze_crops`, `bronze_growth_records`, `bronze_harvests`

#### Silver Layer (Cleansed & Joined)
- `public_silver.silver_crop_details`: Denormalized crop information
- `public_silver.silver_growth_metrics`: Growth rates with window functions
- `public_silver.silver_harvest_details`: Harvest data with days-to-harvest

#### Gold Layer (Business Metrics)
- `public_gold.gold_metrics_by_field`: Aggregated by field + vegetable type
- `public_gold.gold_metrics_by_section`: Aggregated by section + vegetable type
- `public_gold.gold_metrics_by_vegetable_type`: Overall vegetable performance

**Metrics Calculated:**
- Average height/leaf growth rates
- Total harvested quantity (kg)
- Gross revenue (using seed prices)
- Operational expenses (using seed costs)
- Net economic yield
- Profit margin percentage

## 🛠️ Makefile Commands

```bash
make help           # Show all available commands
make start          # Start all services
make stop           # Stop services
make clean          # Remove everything (containers + volumes)
make generate-data  # Generate sample data
make trigger-dag    # Trigger ETL pipeline
make logs           # View logs
make dbt-run        # Run DBT models
make dbt-test       # Run DBT tests
make psql           # Connect to DWH
make psql-oltp      # Connect to OLTP
make test           # Run all tests
```

## 🧪 Testing

### DBT Tests
```bash
make dbt-test

# Or manually:
docker compose exec airflow-webserver bash -c "cd /opt/dbt/vegetable_analytics && dbt test --profiles-dir ."
```

Includes:
- Schema validation (not null, unique, relationships)
- Data quality checks (positive values, reasonable growth rates)
- Custom business logic tests

### Airflow Tests
```bash
docker compose exec airflow-webserver python -m pytest /opt/airflow/tests/ -v
```

Unit tests for DAG tasks and helper functions.

### Pre-commit Hooks
```bash
pre-commit install
pre-commit run --all-files
```

Runs:
- **ruff**: Fast Python linter
- **black**: Code formatter
- **isort**: Import sorting
- **pyupgrade**: Python syntax upgrader
- **mypy**: Type checking
- **bandit**: Security linter
- **gitleaks**: Secret detection

## 🌐 AWS Deployment

### Architecture on AWS

- **Amazon RDS PostgreSQL** (2 instances: OLTP + DWH)
- **Amazon MWAA** (Managed Airflow)
- **Amazon S3** (replacing MinIO)
- **AWS Systems Manager Parameter Store** (secrets)

### Deployment Steps

1. **Create RDS Instances**
```bash
# OLTP Database
aws rds create-db-instance \
  --db-instance-identifier vegetable-db-oltp \
  --db-instance-class db.t3.medium \
  --engine postgres \
  --engine-version 18.2 \
  --master-username veggie_user \
  --master-user-password <PASSWORD> \
  --allocated-storage 100 \
  --db-name vegetables

# DWH Database
aws rds create-db-instance \
  --db-instance-identifier vegetable-db-dwh \
  --db-instance-class db.t3.medium \
  --engine postgres \
  --engine-version 18.2 \
  --master-username dwh_user \
  --master-user-password <PASSWORD> \
  --allocated-storage 200 \
  --db-name analytics_dwh
```

2. **Create S3 Bucket**
```bash
aws s3 mb s3://vegetable-growth-data-prod --region us-east-1
```

3. **Store Secrets**
```bash
aws ssm put-parameter --name "/vegetable-etl/prod/oltp-host" --value "oltp-endpoint.rds.amazonaws.com" --type String
aws ssm put-parameter --name "/vegetable-etl/prod/dwh-host" --value "dwh-endpoint.rds.amazonaws.com" --type String
aws ssm put-parameter --name "/vegetable-etl/prod/oltp-password" --value "<PASSWORD>" --type SecureString
aws ssm put-parameter --name "/vegetable-etl/prod/dwh-password" --value "<PASSWORD>" --type SecureString
```

4. **Create MWAA Environment**
- Upload `requirements.txt` to S3
- Upload DAGs to S3
- Create MWAA environment pointing to S3 paths
- Configure environment variables

5. **No Code Changes Required!**
The pipeline uses environment variables throughout. Simply update:
- `POSTGRES_HOST` → RDS OLTP endpoint
- `DWH_POSTGRES_HOST` → RDS DWH endpoint
- `AWS_S3_ENDPOINT` → (empty for AWS S3)
- `AWS_S3_BUCKET` → S3 bucket name

### Estimated AWS Costs (US-East-1)
- **RDS OLTP** db.t3.medium: ~$80/month
- **RDS DWH** db.t3.medium: ~$80/month
- **MWAA** mw1.medium: ~$550/month
- **S3** Storage (100GB): ~$2.30/month
- **Data transfer**: Variable
- **Total**: ~$712/month (approximate)

## 🧹 Local Development

### Daily Workflow
```bash
# Generate new daily data
make generate-data

# Trigger DAG (or wait for daily schedule)
make trigger-dag

# Monitor in Airflow UI
open http://localhost:8080

# Query results in DWH
make psql
```

### View Logs
```bash
make logs                             # All services
docker compose logs -f airflow-scheduler   # Airflow scheduler
docker compose logs -f postgres-db         # OLTP database
docker compose logs -f postgres-dwh        # DWH database
```

### Reset Everything
```bash
make clean
make start
sleep 60
make generate-data
```

## 🔧 Troubleshooting & Tips

### Common Issues

| Issue | Solution |
|-------|----------|
| Services won't start | `make clean && make start` |
| Can't connect to DB | Check ports 5433/5434 are available |
| DAG import errors | Wait 2-3 min for dependencies to install |
| No data in tables | Run `make generate-data` first |
| MinIO bucket missing | `docker compose restart minio-setup` |

### Key Changes from Original Setup

| Original | Updated |
|----------|---------|
| `docker-compose.yaml` | `compose.yaml` |
| `docker-compose up` | `docker compose up` |
| `requirements.txt` | `pyproject.toml` (uv) |
| Manual CSV upload | Auto-uploaded on startup |
| PostgreSQL mount issue | Fixed with PGDATA var |

### Verify CSV Seeds in MinIO
- Go to http://localhost:9001
- Login (minioadmin/minioadmin)
- Navigate to `vegetable-data` → `seeds/`
- Should see `vegetable_prices.csv` and `harvest_costs.csv`

## 🔧 Configuration

All configuration via environment variables (see `.env.example`):

```bash
# OLTP Database
POSTGRES_HOST=postgres-db
POSTGRES_PORT=5432
POSTGRES_DB=vegetables
POSTGRES_USER=veggie_user
POSTGRES_PASSWORD=veggie_pass
POSTGRES_SCHEMA=public

# DWH Database
DWH_POSTGRES_HOST=postgres-dwh
DWH_POSTGRES_PORT=5432
DWH_POSTGRES_DB=analytics_dwh
DWH_POSTGRES_USER=dwh_user
DWH_POSTGRES_PASSWORD=dwh_pass
DWH_POSTGRES_SCHEMA=public

# MinIO/S3
AWS_S3_ENDPOINT=http://minio:9000
AWS_S3_BUCKET=vegetable-data
AWS_ACCESS_KEY_ID=minioadmin
AWS_SECRET_ACCESS_KEY=minioadmin
AWS_REGION=us-east-1
```

## 🎯 Pipeline Flow

1. **Daily Schedule**: Airflow DAG runs at midnight
2. **File Detection**: S3 sensor checks for new Parquet files
3. **Data Ingestion**: Load Parquet to OLTP `growth_records` table
4. **Data Replication**: Replicate all tables from OLTP → DWH
5. **DBT Seed**: Load CSV seed files (prices, costs) into DWH
6. **DBT Run**: Execute Bronze → Silver → Gold transformations in DWH
7. **DBT Test**: Validate data quality
8. **Success**: Metrics available in Gold layer tables

## 🎬 Demo

See **DEMO.md** for complete presentation script including:
- Architecture explanation
- Live demo walkthrough
- Code structure highlights
- Query examples
- Q&A preparation

## 📈 Monitoring

- **Airflow UI**: http://localhost:8080 - DAG execution status
- **MinIO Console**: http://localhost:9001 - Object storage browser
- **OLTP PostgreSQL**: Port 5433 - Direct database access
- **DWH PostgreSQL**: Port 5434 - Direct database access
- **Logs**: `airflow/logs/` directory or `make logs`

## 🤝 Contributing

1. Follow SQL style guide (lowercase keywords, 2-space indent)
2. No comments in code (self-documenting)
3. Add tests for new models
4. Run pre-commit hooks before committing
5. Update documentation

## 📄 License

MIT

## 💬 Support

For issues or questions:
- Check troubleshooting section
- Review logs: `make logs`
- Open an issue in the repository
