import os
import sys
import unittest
from datetime import datetime
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "..", "dags"))

from vegetable_etl_pipeline.operators.data_loader import load_parquet_to_postgres


class TestDataLoader(unittest.TestCase):
    @patch("vegetable_etl_pipeline.operators.data_loader.get_db_connection")
    @patch("vegetable_etl_pipeline.operators.data_loader.get_s3_client")
    @patch("vegetable_etl_pipeline.operators.data_loader.pd.read_parquet")
    def test_load_parquet_to_postgres_success(
        self, mock_read_parquet, mock_get_s3_client, mock_get_db_conn
    ):
        mock_s3 = MagicMock()
        mock_get_s3_client.return_value = mock_s3

        mock_s3.get_object.return_value = {
            "Body": MagicMock(read=lambda: b"parquet_data")
        }

        mock_df = MagicMock()
        mock_df.__len__.return_value = 2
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
            ),
            (
                1,
                {
                    "crop_id": 2,
                    "record_date": datetime(2024, 1, 15),
                    "height_cm": 30.0,
                    "leaf_count": 12,
                    "phenological_stage": "Flowering",
                    "photo_url": None,
                },
            ),
        ]
        mock_read_parquet.return_value = mock_df

        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        mock_get_db_conn.return_value = mock_conn

        mock_ti = MagicMock()
        mock_ti.xcom_pull.return_value = "growth_records/2024-01-15/data.parquet"

        mock_context = {
            "ti": mock_ti,
        }

        result = load_parquet_to_postgres(**mock_context)

        self.assertEqual(result, 2)
        self.assertEqual(mock_cursor.execute.call_count, 2)
        mock_conn.commit.assert_called_once()
        mock_cursor.close.assert_called_once()
        mock_conn.close.assert_called_once()

    @patch("vegetable_etl_pipeline.operators.data_loader.get_s3_client")
    def test_load_parquet_to_postgres_no_file_key(self, mock_get_s3_client):
        mock_ti = MagicMock()
        mock_ti.xcom_pull.return_value = None

        mock_context = {
            "ti": mock_ti,
        }

        with self.assertRaises(ValueError) as context:
            load_parquet_to_postgres(**mock_context)

        self.assertIn("No parquet file key found", str(context.exception))


if __name__ == "__main__":
    unittest.main()
