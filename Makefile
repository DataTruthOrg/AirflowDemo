.PHONY: help up stop restart logs down test generate-data transform-data validate-data load-seed-csvs shell build rebuild clean demo trigger-pipeline psql-dwh psql-oltp

help:
	@echo "Vegetable Growth Analytics - Available Commands"
	@echo "================================================"
	@echo "make up                  - Start all Docker services"
	@echo "make stop                - Stop all Docker services"
	@echo "make restart             - Restart all Docker services"
	@echo "make logs                - Follow logs from all services"
	@echo "make down                - Remove all containers and volumes"
	@echo "make build               - Build Docker images"
	@echo "make rebuild             - Complete rebuild (down + build + up)"
	@echo "make clean               - Full clean restart (down + volumes + build + up)"
	@echo "make demo                - Quick start demo (up + generate-data + load-seeds)"
	@echo "make test                - Run all tests (unittest + DBT)"
	@echo "make generate-data       - Generate sample data and upload to MinIO"
	@echo "make load-seed-csvs      - Load seed CSVs (prices, costs) into DWH"
	@echo "make transform-data      - Run DBT transformations (Bronze→Silver→Gold)"
	@echo "make validate-data       - Run DBT data quality tests"
	@echo "make trigger-pipeline    - Manually trigger ETL pipeline DAG"
	@echo "make psql-dwh            - Connect to Data Warehouse (analytics)"
	@echo "make psql-oltp           - Connect to OLTP database (operational)"
	@echo "make shell               - Enter Airflow container shell (ipython available)"

up:
	@echo "Starting all services..."
	@export AIRFLOW_UID=$$(id -u) && docker compose up -d
	@echo "Services started. Access Airflow at http://localhost:8080"

stop:
	@echo "Stopping all services..."
	@docker compose stop

restart:
	@echo "Restarting all services..."
	@docker compose restart

logs:
	@docker compose logs -f

down:
	@echo "Removing all containers and volumes..."
	@docker compose down -v
	@echo "Cleanup complete"

build:
	@echo "Building Docker images..."
	@docker compose build --no-cache
	@echo "Build complete"

rebuild: down build up
	@echo "Complete rebuild finished!"

clean:
	@echo "=== Full Clean Restart ==="
	@echo "Step 1/5: Stopping all containers..."
	@docker compose down
	@echo "Step 2/5: Removing all volumes..."
	@docker volume ls -q | grep -E '(dbtdemo|vegetable)' | xargs -r docker volume rm || true
	@echo "Step 3/5: Pruning unused volumes..."
	@docker volume prune -f
	@echo "Step 4/5: Building images..."
	@docker compose build --no-cache
	@echo "Step 5/5: Starting services..."
	@export AIRFLOW_UID=$$(id -u) && docker compose up -d
	@echo "✓ Full clean restart complete! Access Airflow at http://localhost:8080"

demo:
	@echo "=== Starting Demo Environment ==="
	@echo "Step 1/4: Starting all services..."
	@export AIRFLOW_UID=$$(id -u) && docker compose up -d
	@echo "Step 2/4: Waiting for services to be ready (40s)..."
	@sleep 40
	@echo "Step 3/4: Generating sample data..."
	@docker compose exec airflow-webserver python /opt/scripts/generate_data.py
	@echo "Step 4/4: Loading seed CSVs (prices and costs)..."
	@docker compose exec airflow-webserver bash -c "cd /opt/dbt/vegetable_analytics && dbt seed --profiles-dir ."
	@echo ""
	@echo "✓ Demo environment ready!"
	@echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
	@echo "📊 Airflow UI:  http://localhost:8080 (admin/admin)"
	@echo "🗄️  MinIO UI:   http://localhost:9001 (minioadmin/minioadmin)"
	@echo ""
	@echo "Next steps:"
	@echo "  • Trigger the ETL pipeline: make trigger-pipeline"
	@echo "  • Check Airflow logs:       make logs"
	@echo "  • Connect to DWH:           make psql-dwh"
	@echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

test:
	@echo "Running Airflow unit tests..."
	@docker compose exec airflow-webserver python -m unittest discover -s /opt/airflow/tests -v
	@echo "Running DBT data quality tests..."
	@docker compose exec airflow-webserver bash -c "cd /opt/dbt/vegetable_analytics && dbt test --profiles-dir ."

generate-data:
	@echo "Generating sample data..."
	@echo "Waiting for services to be ready..."
	@sleep 10
	@docker compose exec airflow-webserver python /opt/scripts/generate_data.py

load-seed-csvs:
	@echo "Loading seed CSVs (vegetable prices, harvest costs) into DWH..."
	@docker compose exec airflow-webserver bash -c "cd /opt/dbt/vegetable_analytics && dbt seed --profiles-dir ."

transform-data:
	@echo "Running DBT transformations (Bronze → Silver → Gold)..."
	@docker compose exec airflow-webserver bash -c "cd /opt/dbt/vegetable_analytics && dbt run --profiles-dir ."

validate-data:
	@echo "Running DBT data quality tests..."
	@docker compose exec airflow-webserver bash -c "cd /opt/dbt/vegetable_analytics && dbt test --profiles-dir ."

trigger-pipeline:
	@echo "Triggering ETL pipeline DAG..."
	@docker compose exec airflow-webserver airflow dags trigger vegetable_etl_pipeline

psql-dwh:
	@docker compose exec postgres-dwh psql -U dwh_user -d analytics_dwh

psql-oltp:
	@docker compose exec postgres-db psql -U veggie_user -d vegetables

shell:
	@echo "Entering Airflow container (ipython available)..."
	@docker compose exec airflow-webserver bash
