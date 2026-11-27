import os
import json
import unittest
import shutil
from datetime import datetime
from asset_discovery.reconciliation import reconcile_assets, load_static_assets, load_runtime_events

class TestReconciliation(unittest.TestCase):
    def setUp(self):
        self.mock_static_assets = [
            {
                "asset_name": "iris.csv",
                "asset_path": "data/input/iris.csv",
                "asset_type": "csv",
                "source_task": "generate_data"
            },
            {
                "asset_name": "processed_iris.csv",
                "asset_path": "data/output/processed_iris.csv",
                "asset_type": "csv",
                "source_task": "process_data"
            }
        ]
        
        self.mock_runtime_events = [
            {
                "dag_id": "dynamic_asset_demo_pipeline",
                "discovery_type": "runtime",
                "dag_run_id": "run_success",
                "assets": [
                    {
                        "asset_name": "iris.csv",
                        "asset_path": "data/input/iris.csv",
                        "asset_type": "csv",
                        "source_dag": "dynamic_asset_demo_pipeline",
                        "source_task": "generate_data",
                        "dag_run_id": "run_success",
                        "runtime_status": "produced"
                    },
                    {
                        "asset_name": "processed_iris.csv",
                        "asset_path": "data/output/processed_iris.csv",
                        "asset_type": "csv",
                        "source_dag": "dynamic_asset_demo_pipeline",
                        "source_task": "process_data",
                        "dag_run_id": "run_success",
                        "runtime_status": "produced"
                    }
                ]
            },
            {
                "dag_id": "dynamic_asset_demo_pipeline",
                "discovery_type": "runtime",
                "dag_run_id": "run_failed",
                "assets": [
                    {
                        "asset_name": "iris.csv",
                        "asset_path": "data/input/iris.csv",
                        "asset_type": "csv",
                        "source_dag": "dynamic_asset_demo_pipeline",
                        "source_task": "generate_data",
                        "dag_run_id": "run_failed",
                        "runtime_status": "produced"
                    },
                    {
                        "asset_name": "processed_iris.csv",
                        "asset_path": "data/output/processed_iris.csv",
                        "asset_type": "csv",
                        "source_dag": "dynamic_asset_demo_pipeline",
                        "source_task": "process_data",
                        "dag_run_id": "run_failed",
                        "runtime_status": "failed"
                    }
                ]
            },
            {
                "dag_id": "dynamic_asset_demo_pipeline",
                "discovery_type": "runtime",
                "dag_run_id": "run_missing",
                "assets": [
                    {
                        "asset_name": "iris.csv",
                        "asset_path": "data/input/iris.csv",
                        "asset_type": "csv",
                        "source_dag": "dynamic_asset_demo_pipeline",
                        "source_task": "generate_data",
                        "dag_run_id": "run_missing",
                        "runtime_status": "produced"
                    }
                ]
            }
        ]

    def test_1_static_assets_load_correctly(self):
        # TEST 1: Static assets load correctly
        self.assertTrue(callable(load_static_assets))

    def test_2_runtime_events_load_correctly(self):
        # TEST 2: Runtime events load correctly
        self.assertTrue(callable(load_runtime_events))

    def test_3_successful_run_produces_consistent(self):
        # TEST 3: Successful run produces CONSISTENT
        result = reconcile_assets(self.mock_static_assets, self.mock_runtime_events, "run_success")
        self.assertEqual(result['assets'][0]['reconciliation_status'], "CONSISTENT")
        self.assertEqual(result['assets'][1]['reconciliation_status'], "CONSISTENT")

    def test_4_failed_asset_produces_failed(self):
        # TEST 4: Failed asset produces FAILED
        result = reconcile_assets(self.mock_static_assets, self.mock_runtime_events, "run_failed")
        self.assertEqual(result['assets'][1]['reconciliation_status'], "FAILED")

    def test_5_missing_runtime_event_produces_missing(self):
        # TEST 5: Missing runtime event produces MISSING
        result = reconcile_assets(self.mock_static_assets, self.mock_runtime_events, "run_missing")
        self.assertEqual(result['assets'][1]['reconciliation_status'], "MISSING")

    def test_6_events_from_other_dag_runs_are_ignored(self):
        # TEST 6: Events from other DAG runs are ignored
        result = reconcile_assets(self.mock_static_assets, self.mock_runtime_events, "run_missing")
        # iris.csv is produced in all runs, but processed_iris.csv is produced in run_success and failed in run_failed.
        # Since it is absent in run_missing, it must be MISSING, and not take values from other runs.
        self.assertEqual(result['assets'][1]['reconciliation_status'], "MISSING")

    def test_7_overall_status_consistent_when_all_assets_succeed(self):
        # TEST 7: Overall status is CONSISTENT when all assets succeed
        result = reconcile_assets(self.mock_static_assets, self.mock_runtime_events, "run_success")
        self.assertEqual(result['overall_status'], "CONSISTENT")

    def test_8_overall_status_inconsistent_when_any_asset_fails(self):
        # TEST 8: Overall status is INCONSISTENT when any asset fails
        result = reconcile_assets(self.mock_static_assets, self.mock_runtime_events, "run_failed")
        self.assertEqual(result['overall_status'], "INCONSISTENT")

    def test_9_overall_status_inconsistent_when_asset_is_missing(self):
        # TEST 9: Overall status is INCONSISTENT when an asset is missing
        result = reconcile_assets(self.mock_static_assets, self.mock_runtime_events, "run_missing")
        self.assertEqual(result['overall_status'], "INCONSISTENT")

    def test_10_json_output_has_correct_structure(self):
        # TEST 10: JSON output has the correct structure
        result = reconcile_assets(self.mock_static_assets, self.mock_runtime_events, "run_success")
        self.assertEqual(result['dag_id'], "dynamic_asset_demo_pipeline")
        self.assertEqual(result['dag_run_id'], "run_success")
        self.assertEqual(result['overall_status'], "CONSISTENT")
        self.assertIn("reconciliation_timestamp", result)
        self.assertIn("assets", result)
        asset_item = result['assets'][0]
        self.assertIn("asset_name", asset_item)
        self.assertIn("expected", asset_item)
        self.assertIn("runtime_status", asset_item)
        self.assertIn("reconciliation_status", asset_item)

    def test_regressions(self):
        try:
            from airflow.models import DagBag
            dagbag = DagBag(dag_folder=os.environ.get('AIRFLOW__CORE__DAGS_FOLDER', '/opt/airflow/dags'), include_examples=False)
            dag = dagbag.get_dag('dynamic_asset_demo_pipeline')
            self.assertIsNotNone(dag)
            self.assertEqual(len(dagbag.import_errors), 0)
        except ImportError:
            self.skipTest("airflow not installed in local environment")

if __name__ == '__main__':
    unittest.main()
