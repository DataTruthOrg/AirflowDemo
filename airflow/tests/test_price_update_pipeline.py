import os
import sys
import unittest
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dags"))

from price_update_pipeline.operators.csv_updater import (
    update_harvest_costs,
    update_vegetable_prices,
)


class TestPriceUpdatePipeline(unittest.TestCase):
    @patch("price_update_pipeline.operators.csv_updater.get_s3_client")
    def test_update_vegetable_prices_basic(self, mock_get_s3_client):
        mock_s3 = MagicMock()
        mock_get_s3_client.return_value = mock_s3

        csv_data = (
            "vegetable_type_id,common_name,price_per_kg\n"
            "1,Tomato,3.50\n"
            "2,Lettuce,2.80\n"
        )
        mock_s3.get_object.return_value = {
            "Body": MagicMock(read=lambda: csv_data.encode("utf-8"))
        }

        result = update_vegetable_prices(variation_percent=0.1)

        self.assertEqual(result, 2)
        mock_s3.get_object.assert_called_once()
        mock_s3.put_object.assert_called_once()

    @patch("price_update_pipeline.operators.csv_updater.get_s3_client")
    def test_update_harvest_costs_basic(self, mock_get_s3_client):
        mock_s3 = MagicMock()
        mock_get_s3_client.return_value = mock_s3

        csv_data = (
            "vegetable_type_id,common_name,cost_per_kg\n"
            "1,Tomato,0.85\n"
            "2,Lettuce,0.65\n"
        )
        mock_s3.get_object.return_value = {
            "Body": MagicMock(read=lambda: csv_data.encode("utf-8"))
        }

        result = update_harvest_costs(variation_percent=0.1)

        self.assertEqual(result, 2)
        mock_s3.get_object.assert_called_once()
        mock_s3.put_object.assert_called_once()

    @patch("price_update_pipeline.operators.csv_updater.get_s3_client")
    def test_update_prices_with_zero_variation(self, mock_get_s3_client):
        mock_s3 = MagicMock()
        mock_get_s3_client.return_value = mock_s3

        csv_data = "vegetable_type_id,common_name,price_per_kg\n" "1,Tomato,3.50\n"
        mock_s3.get_object.return_value = {
            "Body": MagicMock(read=lambda: csv_data.encode("utf-8"))
        }

        result = update_vegetable_prices(variation_percent=0.0)

        self.assertEqual(result, 1)

        call_args = mock_s3.put_object.call_args
        uploaded_body = call_args[1]["Body"]

        self.assertIn("3.50", uploaded_body)

    @patch("price_update_pipeline.operators.csv_updater.get_s3_client")
    def test_update_prices_s3_error(self, mock_get_s3_client):
        mock_s3 = MagicMock()
        mock_get_s3_client.return_value = mock_s3

        mock_s3.get_object.side_effect = Exception("S3 read error")

        with self.assertRaises(Exception) as context:
            update_vegetable_prices(variation_percent=0.1)

        self.assertIn("S3 read error", str(context.exception))

    @patch("price_update_pipeline.operators.csv_updater.get_s3_client")
    def test_update_costs_s3_error(self, mock_get_s3_client):
        mock_s3 = MagicMock()
        mock_get_s3_client.return_value = mock_s3

        mock_s3.get_object.side_effect = Exception("S3 read error")

        with self.assertRaises(Exception) as context:
            update_harvest_costs(variation_percent=0.1)

        self.assertIn("S3 read error", str(context.exception))

    @patch("price_update_pipeline.operators.csv_updater.get_s3_client")
    def test_update_prices_with_negative_variation(self, mock_get_s3_client):
        mock_s3 = MagicMock()
        mock_get_s3_client.return_value = mock_s3

        csv_data = "vegetable_type_id,common_name,price_per_kg\n" "1,Tomato,3.50\n"
        mock_s3.get_object.return_value = {
            "Body": MagicMock(read=lambda: csv_data.encode("utf-8"))
        }

        result = update_vegetable_prices(variation_percent=-0.05)

        self.assertEqual(result, 1)
        mock_s3.put_object.assert_called_once()


if __name__ == "__main__":
    unittest.main()
