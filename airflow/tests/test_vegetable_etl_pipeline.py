import os
import sys
import unittest
from datetime import datetime
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dags"))

from common.utils.connections import get_db_connection, get_s3_client
from vegetable_etl_pipeline.operators.data_loader import load_parquet_to_postgres
from vegetable_etl_pipeline.sensors.s3_file_sensor import check_new_file_in_s3


class TestVegetableETLPipeline(unittest.TestCase):
    @patch("common.utils.connections.boto3.client")
    def test_get_s3_client(self, mock_boto_client):
        mock_client = MagicMock()
        mock_boto_client.return_value = mock_client

        client = get_s3_client()

        self.assertIsNotNone(client)
        mock_boto_client.assert_called_once()

    @patch("common.utils.connections.psycopg2.connect")
    def test_get_db_connection(self, mock_connect):
        mock_conn = MagicMock()
        mock_connect.return_value = mock_conn

        conn = get_db_connection()

        self.assertIsNotNone(conn)
        mock_connect.assert_called_once()

    @patch("vegetable_etl_pipeline.sensors.s3_file_sensor.get_s3_client")
    def test_check_new_file_in_s3_file_exists(self, mock_get_s3_client):
        mock_s3 = MagicMock()
        mock_get_s3_client.return_value = mock_s3

        mock_s3.list_objects_v2.return_value = {
            "Contents": [{"Key": "growth_records/2024-01-15/data.parquet"}]
        }

        mock_context = {"execution_date": datetime(2024, 1, 15), "ti": MagicMock()}

        result = check_new_file_in_s3(**mock_context)

        self.assertTrue(result)
        mock_context["ti"].xcom_push.assert_called_once_with(
            key="parquet_file_key", value="growth_records/2024-01-15/data.parquet"
        )

    @patch("vegetable_etl_pipeline.sensors.s3_file_sensor.get_s3_client")
    def test_check_new_file_in_s3_no_file(self, mock_get_s3_client):
        mock_s3 = MagicMock()
        mock_get_s3_client.return_value = mock_s3

        mock_s3.list_objects_v2.return_value = {}

        mock_context = {"execution_date": datetime(2024, 1, 15), "ti": MagicMock()}

        result = check_new_file_in_s3(**mock_context)

        self.assertFalse(result)

    @patch("vegetable_etl_pipeline.operators.data_loader.get_db_connection")
    @patch("vegetable_etl_pipeline.operators.data_loader.get_s3_client")
    @patch("vegetable_etl_pipeline.operators.data_loader.pd.read_parquet")
    def test_load_parquet_to_postgres(
        self, mock_read_parquet, mock_get_s3_client, mock_get_db_conn
    ):
        mock_s3 = MagicMock()
        mock_get_s3_client.return_value = mock_s3

        mock_s3.get_object.return_value = {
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
                    "photo_url": "s3://photos/test.jpg",
                },
            )
        ]
        mock_read_parquet.return_value = mock_df

        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        mock_get_db_conn.return_value = mock_conn

        mock_ti = MagicMock()
        mock_ti.xcom_pull.return_value = "growth_records/2024-01-15/data.parquet"

        mock_context = {"ti": mock_ti}

        result = load_parquet_to_postgres(**mock_context)

        self.assertEqual(result, 1)
        mock_cursor.execute.assert_called()
        mock_conn.commit.assert_called_once()

    @patch("vegetable_etl_pipeline.sensors.s3_file_sensor.get_s3_client")
    def test_check_new_file_in_s3_exception(self, mock_get_s3_client):
        mock_s3 = MagicMock()
        mock_get_s3_client.return_value = mock_s3

        mock_s3.list_objects_v2.side_effect = Exception("S3 Error")

        mock_context = {"execution_date": datetime(2024, 1, 15), "ti": MagicMock()}

        result = check_new_file_in_s3(**mock_context)

        self.assertFalse(result)


if __name__ == "__main__":
    unittest.main()
