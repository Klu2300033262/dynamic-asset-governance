import os
import json
import unittest
import tempfile
from unittest.mock import patch
from datetime import datetime
from airflow.models import DagBag, TaskInstance, DagRun
from airflow.utils.state import State
from airflow.utils import timezone
from asset_discovery.runtime_discovery import on_task_success, on_task_failure, get_data_dir

class TestRuntimeDiscovery(unittest.TestCase):
    def setUp(self):
        self.dag_folder = os.environ.get('AIRFLOW__CORE__DAGS_FOLDER', '/opt/airflow/dags')
        self.dagbag = DagBag(dag_folder=self.dag_folder, include_examples=False)
        self.dag_id = 'dynamic_asset_demo_pipeline'
        self.dag = self.dagbag.get_dag(self.dag_id)
        
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        self.data_dir = self.temp_dir.name
        for target in (
            'asset_discovery.runtime_discovery.get_data_dir',
            'asset_discovery.static_discovery.get_data_dir',
        ):
            mock = patch(target, return_value=self.data_dir)
            mock.start()
            self.addCleanup(mock.stop)
        for target in (
            'asset_registry.registry.register_runtime_event',
            'asset_registry.registry.register_asset',
            'scheduling.dataset_trigger.process_asset_trigger',
            'lineage.lineage.register_asset_dependency',
        ):
            mock = patch(target)
            mock.start()
            self.addCleanup(mock.stop)
        self.runtime_file = os.path.join(self.data_dir, 'discovery', 'runtime_assets.json')

    def _create_mock_context(self, task_id, run_id, logical_date):
        task = self.dag.get_task(task_id)
        dag_run = DagRun(
            dag_id=self.dag_id,
            run_id=run_id,
            execution_date=logical_date,
            state=State.RUNNING
        )
        ti = TaskInstance(task=task, run_id=run_id)
        ti.dag_run = dag_run
        
        context = {
            'task_instance': ti,
            'logical_date': logical_date,
            'execution_date': logical_date
        }
        return context

    def test_runtime_discovery_module_loads(self):
        # TEST 1: Runtime discovery module loads successfully
        from asset_discovery import runtime_discovery
        self.assertIsNotNone(runtime_discovery)

    def test_successful_task_execution_records_asset(self):
        logical_date = timezone.utcnow()
        run_id = 'test_run_success_1'
        
        # TEST 2 & 3: Run success callbacks
        ctx_gen = self._create_mock_context('generate_data', run_id, logical_date)
        on_task_success(ctx_gen)
        
        ctx_proc = self._create_mock_context('process_data', run_id, logical_date)
        on_task_success(ctx_proc)
        
        self.assertTrue(os.path.exists(self.runtime_file), "Runtime file should be created.")
        with open(self.runtime_file, 'r', encoding='utf-8') as f:
            runs = json.load(f)
            
        self.assertEqual(len(runs), 1)
        run_record = runs[0]
        
        # TEST 6, 8, 10: Verify run parameters
        self.assertEqual(run_record['dag_id'], self.dag_id)
        self.assertEqual(run_record['dag_run_id'], run_id)
        self.assertEqual(run_record['discovery_type'], 'runtime')
        
        assets = sorted(run_record['assets'], key=lambda a: a['asset_name'])
        self.assertEqual(len(assets), 2)
        
        # TEST 4, 5, 7, 9: Verify asset 1 details
        asset1 = assets[0]
        self.assertEqual(asset1['asset_name'], 'iris.csv')
        self.assertEqual(asset1['asset_path'], 'data/input/iris.csv')
        self.assertEqual(asset1['asset_type'], 'csv')
        self.assertEqual(asset1['source_dag'], self.dag_id)
        self.assertEqual(asset1['source_task'], 'generate_data')
        self.assertEqual(asset1['dag_run_id'], run_id)
        self.assertEqual(asset1['runtime_status'], 'produced')
        self.assertEqual(asset1['execution_timestamp'], logical_date.isoformat())
        self.assertEqual(asset1['discovery_type'], 'runtime')
        
        # Verify asset 2 details
        asset2 = assets[1]
        self.assertEqual(asset2['asset_name'], 'processed_iris.csv')
        self.assertEqual(asset2['source_task'], 'process_data')
        self.assertEqual(asset2['runtime_status'], 'produced')

    def test_failed_task_records_failed_status(self):
        # TEST 11: Failed asset-producing task does not produce a false "produced" record.
        logical_date = timezone.utcnow()
        run_id = 'test_run_failed_1'
        
        ctx_proc = self._create_mock_context('process_data', run_id, logical_date)
        on_task_failure(ctx_proc)
        
        with open(self.runtime_file, 'r', encoding='utf-8') as f:
            runs = json.load(f)
            
        run_record = runs[0]
        asset = run_record['assets'][0]
        self.assertEqual(asset['asset_name'], 'processed_iris.csv')
        self.assertEqual(asset['runtime_status'], 'failed')

    def test_multiple_dag_runs_remain_distinguishable(self):
        # TEST 12: Multiple DAG runs remain distinguishable
        logical_date_1 = timezone.utcnow()
        run_id_1 = 'run_1'
        ctx_gen_1 = self._create_mock_context('generate_data', run_id_1, logical_date_1)
        on_task_success(ctx_gen_1)
        
        logical_date_2 = timezone.utcnow()
        run_id_2 = 'run_2'
        ctx_gen_2 = self._create_mock_context('generate_data', run_id_2, logical_date_2)
        on_task_success(ctx_gen_2)
        
        with open(self.runtime_file, 'r', encoding='utf-8') as f:
            runs = json.load(f)
            
        self.assertEqual(len(runs), 2, "Both runs should exist in the JSON file.")
        self.assertEqual(runs[0]['dag_run_id'], 'run_1')
        self.assertEqual(runs[1]['dag_run_id'], 'run_2')

    def test_static_discovery_still_works(self):
        # TEST 13: Static discovery still works
        from asset_discovery.static_discovery import run_discovery
        static_assets = run_discovery()
        self.assertEqual(len(static_assets), 2)
        self.assertEqual(static_assets[0]['discovery_type'], 'static')

if __name__ == '__main__':
    unittest.main()
