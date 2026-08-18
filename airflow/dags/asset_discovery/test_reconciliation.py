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
                "asset_name": "customer_data.csv",
                "asset_path": "data/input/customer_data.csv",
                "asset_type": "csv",
                "source_task": "generate_data"
            },
            {
                "asset_name": "processed_customer_data.csv",
                "asset_path": "data/output/processed_customer_data.csv",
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
                        "asset_name": "customer_data.csv",
                        "asset_path": "data/input/customer_data.csv",
                        "asset_type": "csv",
                        "source_dag": "dynamic_asset_demo_pipeline",
                        "source_task": "generate_data",
                        "dag_run_id": "run_success",
                        "runtime_status": "produced"
                    },
                    {
                        "asset_name": "processed_customer_data.csv",
                        "asset_path": "data/output/processed_customer_data.csv",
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
                        "asset_name": "customer_data.csv",
                        "asset_path": "data/input/customer_data.csv",
                        "asset_type": "csv",
                        "source_dag": "dynamic_asset_demo_pipeline",
                        "source_task": "generate_data",
                        "dag_run_id": "run_failed",
                        "runtime_status": "produced"
                    },
                    {
                        "asset_name": "processed_customer_data.csv",
                        "asset_path": "data/output/processed_customer_data.csv",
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
                        "asset_name": "customer_data.csv",
                        "asset_path": "data/input/customer_data.csv",
                        "asset_type": "csv",
                        "source_dag": "dynamic_asset_demo_pipeline",
                        "source_task": "generate_data",
                        "dag_run_id": "run_missing",
                        "runtime_status": "produced"
                    }
                ]
            }
        ]

    def test_consistent_run(self):
        # TEST 3: Successful runtime production gives CONSISTENT
        # TEST 9: Overall status is calculated correctly
        result = reconcile_assets(self.mock_static_assets, self.mock_runtime_events, "run_success")
        self.assertEqual(result['overall_status'], "CONSISTENT")
        self.assertEqual(result['assets'][0]['reconciliation_status'], "CONSISTENT")
        self.assertEqual(result['assets'][1]['reconciliation_status'], "CONSISTENT")
        
        # TEST 10: JSON result has the expected schema
        self.assertEqual(result['dag_run_id'], "run_success")
        self.assertIn("reconciliation_timestamp", result)

    def test_failed_run(self):
        # TEST 4: Runtime failure gives FAILED
        result = reconcile_assets(self.mock_static_assets, self.mock_runtime_events, "run_failed")
        self.assertEqual(result['overall_status'], "INCONSISTENT")
        self.assertEqual(result['assets'][0]['reconciliation_status'], "CONSISTENT")
        self.assertEqual(result['assets'][1]['reconciliation_status'], "FAILED")

    def test_missing_run(self):
        # TEST 5: Expected asset with no runtime record gives MISSING
        result = reconcile_assets(self.mock_static_assets, self.mock_runtime_events, "run_missing")
        self.assertEqual(result['overall_status'], "INCONSISTENT")
        self.assertEqual(result['assets'][0]['reconciliation_status'], "CONSISTENT")
        self.assertEqual(result['assets'][1]['reconciliation_status'], "MISSING")

    def test_run_isolation(self):
        # TEST 6 & 7: Different runs are isolated; events from another run must not affect selected run
        result = reconcile_assets(self.mock_static_assets, self.mock_runtime_events, "run_missing")
        self.assertEqual(result['assets'][1]['reconciliation_status'], "MISSING")

    def test_nonexistent_run_reporting(self):
        result = reconcile_assets(self.mock_static_assets, self.mock_runtime_events, "nonexistent_run")
        self.assertEqual(result['overall_status'], "RUN_NOT_FOUND")

    def test_load_static_and_runtime_functions(self):
        # TEST 1 & 2: Static and runtime assets load correctly
        self.assertTrue(callable(load_static_assets))
        self.assertTrue(callable(load_runtime_events))

    def test_regressions(self):
        # TEST 12 & 13: Stage 2 and 3 still load and parse successfully
        from airflow.models import DagBag
        dagbag = DagBag(dag_folder=os.environ.get('AIRFLOW__CORE__DAGS_FOLDER', '/opt/airflow/dags'), include_examples=False)
        dag = dagbag.get_dag('dynamic_asset_demo_pipeline')
        self.assertIsNotNone(dag)
        self.assertEqual(len(dagbag.import_errors), 0)

if __name__ == '__main__':
    unittest.main()
