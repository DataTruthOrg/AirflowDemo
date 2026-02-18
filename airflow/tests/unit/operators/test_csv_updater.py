import os
import sys
import unittest
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "..", "dags"))

from price_update_pipeline.operators.csv_updater import (
    update_harvest_costs,
    update_vegetable_prices,
)


class TestCSVUpdater(unittest.TestCase):
    @patch("price_update_pipeline.operators.csv_updater.get_s3_client")
    def test_update_vegetable_prices_success(self, mock_get_s3_client):
        mock_s3 = MagicMock()
        mock_get_s3_client.return_value = mock_s3

        csv_data = "vegetable_type_id,price_per_kg\n1,2.50\n2,3.00\n"
        mock_s3.get_object.return_value = {
            "Body": MagicMock(read=lambda: csv_data.encode("utf-8"))
        }

        result = update_vegetable_prices(variation_percent=0.1)

        self.assertEqual(result, 2)
        mock_s3.get_object.assert_called_once()
        mock_s3.put_object.assert_called_once()

        call_args = mock_s3.put_object.call_args
        self.assertEqual(call_args[1]["Key"], "seeds/vegetable_prices.csv")
        self.assertEqual(call_args[1]["ContentType"], "text/csv")

    @patch("price_update_pipeline.operators.csv_updater.get_s3_client")
    def test_update_harvest_costs_success(self, mock_get_s3_client):
        mock_s3 = MagicMock()
        mock_get_s3_client.return_value = mock_s3

        csv_data = "vegetable_type_id,cost_per_kg\n1,1.50\n2,2.00\n"
        mock_s3.get_object.return_value = {
            "Body": MagicMock(read=lambda: csv_data.encode("utf-8"))
        }

        result = update_harvest_costs(variation_percent=0.1)

        self.assertEqual(result, 2)
        mock_s3.get_object.assert_called_once()
        mock_s3.put_object.assert_called_once()

        call_args = mock_s3.put_object.call_args
        self.assertEqual(call_args[1]["Key"], "seeds/harvest_costs.csv")
        self.assertEqual(call_args[1]["ContentType"], "text/csv")

    @patch("price_update_pipeline.operators.csv_updater.get_s3_client")
    def test_update_vegetable_prices_s3_error(self, mock_get_s3_client):
        mock_s3 = MagicMock()
        mock_get_s3_client.return_value = mock_s3

        mock_s3.get_object.side_effect = Exception("S3 connection error")

        with self.assertRaises(Exception) as context:
            update_vegetable_prices(variation_percent=0.1)

        self.assertIn("S3 connection error", str(context.exception))


if __name__ == "__main__":
    unittest.main()
