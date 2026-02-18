import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dags"))


class TestPriceUpdateDAG(unittest.TestCase):
    def test_dag_loaded(self):
        from airflow.models import DagBag

        dagbag = DagBag(
            dag_folder=os.path.join(os.path.dirname(__file__), "..", "dags")
        )

        self.assertIn("price_update_pipeline", dagbag.dags)
        self.assertEqual(len(dagbag.import_errors), 0)

    def test_dag_structure(self):
        from airflow.models import DagBag

        dagbag = DagBag(
            dag_folder=os.path.join(os.path.dirname(__file__), "..", "dags")
        )
        dag = dagbag.dags.get("price_update_pipeline")

        self.assertIsNotNone(dag)

        expected_tasks = [
            "update_vegetable_prices",
            "update_harvest_costs",
            "reload_pricing_data",
            "recalculate_gold_metrics",
            "validate_pricing_data",
        ]

        for task_id in expected_tasks:
            self.assertIn(task_id, dag.task_ids)

    def test_dag_dependencies(self):
        from airflow.models import DagBag

        dagbag = DagBag(
            dag_folder=os.path.join(os.path.dirname(__file__), "..", "dags")
        )
        dag = dagbag.dags.get("price_update_pipeline")

        update_prices_task = dag.get_task("update_vegetable_prices")
        update_costs_task = dag.get_task("update_harvest_costs")
        reload_task = dag.get_task("reload_pricing_data")
        recalculate_task = dag.get_task("recalculate_gold_metrics")
        validate_task = dag.get_task("validate_pricing_data")

        self.assertIn(reload_task, update_prices_task.downstream_list)
        self.assertIn(reload_task, update_costs_task.downstream_list)

        self.assertIn(recalculate_task, reload_task.downstream_list)

        self.assertIn(validate_task, recalculate_task.downstream_list)

    def test_dag_schedule(self):
        from airflow.models import DagBag

        dagbag = DagBag(
            dag_folder=os.path.join(os.path.dirname(__file__), "..", "dags")
        )
        dag = dagbag.dags.get("price_update_pipeline")

        self.assertEqual(dag.schedule_interval, "0 0 1 * *")

    def test_dag_default_args(self):
        from airflow.models import DagBag

        dagbag = DagBag(
            dag_folder=os.path.join(os.path.dirname(__file__), "..", "dags")
        )
        dag = dagbag.dags.get("price_update_pipeline")

        self.assertEqual(dag.default_args.get("owner"), "data-engineering")
        self.assertEqual(dag.default_args.get("retries"), 2)
        self.assertFalse(dag.catchup)

    def test_task_operators(self):
        from airflow.models import DagBag
        from airflow.operators.python import PythonOperator

        dagbag = DagBag(
            dag_folder=os.path.join(os.path.dirname(__file__), "..", "dags")
        )
        dag = dagbag.dags.get("price_update_pipeline")

        for task_id in dag.task_ids:
            task = dag.get_task(task_id)
            self.assertIsInstance(task, PythonOperator)


if __name__ == "__main__":
    unittest.main()
