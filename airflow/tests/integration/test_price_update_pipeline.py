import os
import sys
import unittest
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "dags"))

from price_update_pipeline.operators.csv_updater import (
    update_harvest_costs,
    update_vegetable_prices,
)
from vegetable_etl_pipeline.operators.dbt_runner import run_dbt_command


class TestPriceUpdatePipelineIntegration(unittest.TestCase):
    @patch("vegetable_etl_pipeline.operators.dbt_runner.subprocess.run")
    @patch("vegetable_etl_pipeline.operators.dbt_runner.get_db_config")
    @patch("price_update_pipeline.operators.csv_updater.get_s3_client")
    def test_full_price_update_flow(
        self, mock_get_s3_client, mock_get_db_config, mock_subprocess
    ):
        mock_s3 = MagicMock()
        mock_get_s3_client.return_value = mock_s3

        prices_csv = (
            "vegetable_type_id,common_name,price_per_kg\n"
            "1,Tomato,3.50\n"
            "2,Lettuce,2.80\n"
        )
        mock_s3.get_object.return_value = {
            "Body": MagicMock(read=lambda: prices_csv.encode("utf-8"))
        }

        prices_result = update_vegetable_prices(variation_percent=0.05)
        self.assertEqual(prices_result, 2)

        costs_csv = (
            "vegetable_type_id,common_name,cost_per_kg\n"
            "1,Tomato,0.85\n"
            "2,Lettuce,0.65\n"
        )
        mock_s3.get_object.return_value = {
            "Body": MagicMock(read=lambda: costs_csv.encode("utf-8"))
        }

        costs_result = update_harvest_costs(variation_percent=0.05)
        self.assertEqual(costs_result, 2)

        self.assertEqual(mock_s3.put_object.call_count, 2)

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
        mock_result.stdout = "DBT seed completed"
        mock_result.stderr = ""
        mock_subprocess.return_value = mock_result

        dbt_result = run_dbt_command("seed")
        self.assertEqual(dbt_result, "DBT seed completed")

    @patch("price_update_pipeline.operators.csv_updater.get_s3_client")
    def test_price_update_with_error_handling(self, mock_get_s3_client):
        mock_s3 = MagicMock()
        mock_get_s3_client.return_value = mock_s3

        mock_s3.get_object.side_effect = Exception("S3 connection lost")

        with self.assertRaises(Exception) as context:
            update_vegetable_prices(variation_percent=0.05)

        self.assertIn("S3 connection lost", str(context.exception))

    @patch("price_update_pipeline.operators.csv_updater.get_s3_client")
    def test_both_updates_in_sequence(self, mock_get_s3_client):
        mock_s3 = MagicMock()
        mock_get_s3_client.return_value = mock_s3

        prices_csv = "vegetable_type_id,common_name,price_per_kg\n1,Tomato,3.50\n"
        costs_csv = "vegetable_type_id,common_name,cost_per_kg\n1,Tomato,0.85\n"

        mock_s3.get_object.side_effect = [
            {"Body": MagicMock(read=lambda: prices_csv.encode("utf-8"))},
            {"Body": MagicMock(read=lambda: costs_csv.encode("utf-8"))},
        ]

        prices_result = update_vegetable_prices(variation_percent=0.1)
        costs_result = update_harvest_costs(variation_percent=0.1)

        self.assertEqual(prices_result, 1)
        self.assertEqual(costs_result, 1)

        self.assertEqual(mock_s3.get_object.call_count, 2)
        self.assertEqual(mock_s3.put_object.call_count, 2)

        first_put_call = mock_s3.put_object.call_args_list[0]
        second_put_call = mock_s3.put_object.call_args_list[1]

        self.assertEqual(first_put_call[1]["Key"], "seeds/vegetable_prices.csv")
        self.assertEqual(second_put_call[1]["Key"], "seeds/harvest_costs.csv")


if __name__ == "__main__":
    unittest.main()
