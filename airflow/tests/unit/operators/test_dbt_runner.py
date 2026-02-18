import os
import sys
import unittest
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "..", "dags"))

from vegetable_etl_pipeline.operators.dbt_runner import get_dbt_env, run_dbt_command


class TestDBTRunner(unittest.TestCase):
    @patch("vegetable_etl_pipeline.operators.dbt_runner.get_db_config")
    def test_get_dbt_env(self, mock_get_db_config):
        mock_get_db_config.return_value = {
            "host": "localhost",
            "port": "5432",
            "user": "test_user",
            "password": "test_pass",
            "database": "test_db",
            "schema": "public",
        }

        env = get_dbt_env()

        self.assertEqual(env["POSTGRES_HOST"], "localhost")
        self.assertEqual(env["POSTGRES_PORT"], "5432")
        self.assertEqual(env["POSTGRES_USER"], "test_user")
        self.assertEqual(env["POSTGRES_PASSWORD"], "test_pass")
        self.assertEqual(env["POSTGRES_DB"], "test_db")
        self.assertEqual(env["POSTGRES_SCHEMA"], "public")
        self.assertIn("PATH", env)

    @patch("vegetable_etl_pipeline.operators.dbt_runner.subprocess.run")
    @patch("vegetable_etl_pipeline.operators.dbt_runner.get_dbt_env")
    def test_run_dbt_command_success(self, mock_get_dbt_env, mock_subprocess):
        mock_get_dbt_env.return_value = {
            "POSTGRES_HOST": "localhost",
            "POSTGRES_PORT": "5432",
            "POSTGRES_USER": "test_user",
            "POSTGRES_PASSWORD": "test_pass",
            "POSTGRES_DB": "test_db",
            "POSTGRES_SCHEMA": "public",
            "PATH": "/usr/bin",
        }

        mock_result = MagicMock()
        mock_result.returncode = 0
        mock_result.stdout = "DBT run completed successfully"
        mock_result.stderr = ""
        mock_subprocess.return_value = mock_result

        result = run_dbt_command("run")

        self.assertEqual(result, "DBT run completed successfully")
        mock_subprocess.assert_called_once()

    @patch("vegetable_etl_pipeline.operators.dbt_runner.subprocess.run")
    @patch("vegetable_etl_pipeline.operators.dbt_runner.get_dbt_env")
    def test_run_dbt_command_failure(self, mock_get_dbt_env, mock_subprocess):
        mock_get_dbt_env.return_value = {
            "POSTGRES_HOST": "localhost",
            "POSTGRES_PORT": "5432",
            "POSTGRES_USER": "test_user",
            "POSTGRES_PASSWORD": "test_pass",
            "POSTGRES_DB": "test_db",
            "POSTGRES_SCHEMA": "public",
            "PATH": "/usr/bin",
        }

        mock_result = MagicMock()
        mock_result.returncode = 1
        mock_result.stdout = ""
        mock_result.stderr = "DBT command failed"
        mock_subprocess.return_value = mock_result

        with self.assertRaises(Exception) as context:
            run_dbt_command("run")

        self.assertIn("DBT command failed with return code 1", str(context.exception))


if __name__ == "__main__":
    unittest.main()
