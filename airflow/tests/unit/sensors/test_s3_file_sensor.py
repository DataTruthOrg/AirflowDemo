import os
import sys
import unittest
from datetime import datetime
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "..", "dags"))

from vegetable_etl_pipeline.sensors.s3_file_sensor import check_new_file_in_s3


class TestS3FileSensor(unittest.TestCase):
    @patch("vegetable_etl_pipeline.sensors.s3_file_sensor.get_s3_client")
    def test_check_new_file_in_s3_file_exists(self, mock_get_s3_client):
        mock_s3 = MagicMock()
        mock_get_s3_client.return_value = mock_s3

        mock_s3.list_objects_v2.return_value = {
            "Contents": [{"Key": "growth_records/2024-01-15/data.parquet"}]
        }

        mock_ti = MagicMock()
        mock_context = {"execution_date": datetime(2024, 1, 15), "ti": mock_ti}

        result = check_new_file_in_s3(**mock_context)

        self.assertTrue(result)
        mock_ti.xcom_push.assert_called_once_with(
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

    @patch("vegetable_etl_pipeline.sensors.s3_file_sensor.get_s3_client")
    def test_check_new_file_in_s3_non_parquet_files(self, mock_get_s3_client):
        mock_s3 = MagicMock()
        mock_get_s3_client.return_value = mock_s3

        mock_s3.list_objects_v2.return_value = {
            "Contents": [
                {"Key": "growth_records/2024-01-15/data.csv"},
                {"Key": "growth_records/2024-01-15/readme.txt"},
            ]
        }

        mock_context = {"execution_date": datetime(2024, 1, 15), "ti": MagicMock()}

        result = check_new_file_in_s3(**mock_context)

        self.assertFalse(result)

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
