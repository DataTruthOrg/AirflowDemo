import os
import sys
import unittest
from datetime import datetime
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "dags"))

from vegetable_etl_pipeline.operators.data_loader import load_parquet_to_postgres
from vegetable_etl_pipeline.operators.dbt_runner import run_dbt_command
from vegetable_etl_pipeline.sensors.s3_file_sensor import check_new_file_in_s3


class TestVegetableETLPipelineIntegration(unittest.TestCase):
    @patch("vegetable_etl_pipeline.operators.dbt_runner.subprocess.run")
    @patch("vegetable_etl_pipeline.operators.dbt_runner.get_db_config")
    @patch("vegetable_etl_pipeline.operators.data_loader.get_db_connection")
    @patch("vegetable_etl_pipeline.operators.data_loader.get_s3_client")
    @patch("vegetable_etl_pipeline.operators.data_loader.pd.read_parquet")
    @patch("vegetable_etl_pipeline.sensors.s3_file_sensor.get_s3_client")
    def test_full_pipeline_flow(
        self,
        mock_sensor_s3,
        mock_read_parquet,
        mock_loader_s3,
        mock_get_db_conn,
        mock_get_db_config,
        mock_subprocess,
    ):
        mock_s3_sensor = MagicMock()
        mock_sensor_s3.return_value = mock_s3_sensor
        mock_s3_sensor.list_objects_v2.return_value = {
            "Contents": [{"Key": "growth_records/2024-01-15/data.parquet"}]
        }

        mock_ti = MagicMock()
        sensor_context = {"execution_date": datetime(2024, 1, 15), "ti": mock_ti}

        sensor_result = check_new_file_in_s3(**sensor_context)
        self.assertTrue(sensor_result)

        mock_s3_loader = MagicMock()
        mock_loader_s3.return_value = mock_s3_loader
        mock_s3_loader.get_object.return_value = {
            "Body": MagicMock(read=lambda: b"parquet_data")
        }

        mock_df = MagicMock()
        mock_df.__len__.return_value = 1
        mock_df.iterrows.return_value = [
            (
                0,
                {
                    "crop_id": 1,
                    "record_date": datetime(2024, 1, 15),
                    "height_cm": 25.5,
                    "leaf_count": 10,
                    "phenological_stage": "Vegetative Growth",
                    "photo_url": None,
                },
            )
        ]
        mock_read_parquet.return_value = mock_df

        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        mock_get_db_conn.return_value = mock_conn

        mock_ti.xcom_pull.return_value = "growth_records/2024-01-15/data.parquet"
        loader_context = {"ti": mock_ti}

        load_result = load_parquet_to_postgres(**loader_context)
        self.assertEqual(load_result, 1)

        mock_get_db_config.return_value = {
            "host": "localhost",
            "port": "5432",
            "user": "test_user",
            "password": "test_pass",
            "database": "test_db",
            "schema": "public",
        }

        mock_result = MagicMock()
        mock_result.returncode = 0
        mock_result.stdout = "DBT completed"
        mock_result.stderr = ""
        mock_subprocess.return_value = mock_result

        dbt_result = run_dbt_command("run")
        self.assertEqual(dbt_result, "DBT completed")


if __name__ == "__main__":
    unittest.main()
