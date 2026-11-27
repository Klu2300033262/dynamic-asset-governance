import os
import unittest
import tempfile
from unittest.mock import patch
from airflow.models import DagBag
from asset_discovery.static_discovery import run_discovery

class TestStaticAssetDiscovery(unittest.TestCase):
    def setUp(self):
        self.dag_folder = os.environ.get('AIRFLOW__CORE__DAGS_FOLDER', '/opt/airflow/dags')
        self.dagbag = DagBag(dag_folder=self.dag_folder, include_examples=False)
        self.dag_id = 'dynamic_asset_demo_pipeline'
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        for target, kwargs in (
            ('asset_discovery.static_discovery.get_data_dir', {'return_value': self.temp_dir.name}),
            ('asset_registry.registry.register_asset', {}),
            ('lineage.lineage.register_asset_dependency', {}),
        ):
            mock = patch(target, **kwargs)
            mock.start()
            self.addCleanup(mock.stop)
        
    def test_dag_loads_successfully(self):
        # TEST 1: The DAG can be loaded successfully
        dag = self.dagbag.get_dag(self.dag_id)
        self.assertIsNotNone(dag, f"DAG '{self.dag_id}' failed to load from '{self.dag_folder}'")
        self.assertEqual(len(self.dagbag.import_errors), 0, f"Import errors: {self.dagbag.import_errors}")

    def test_discovered_assets_correctness(self):
        # Run discovery
        assets = run_discovery()
        
        # TEST 2: The expected assets are discovered
        self.assertEqual(len(assets), 2, f"Expected 2 assets, found {len(assets)}")
        
        # Sort by asset_name to assert consistently
        assets_sorted = sorted(assets, key=lambda a: a['asset_name'])
        
        # TEST 3, 4, 5, 6, 7: Checking names, paths, types, source DAG, source task, discovery type
        asset1 = assets_sorted[0]
        self.assertEqual(asset1['asset_name'], 'iris.csv')
        self.assertEqual(asset1['asset_path'], 'data/input/iris.csv')
        self.assertEqual(asset1['asset_type'], 'csv')
        self.assertEqual(asset1['source_dag'], self.dag_id)
        self.assertEqual(asset1['source_task'], 'generate_data')
        self.assertEqual(asset1['discovery_type'], 'static')
        self.assertIn('discovery_timestamp', asset1)
        
        asset2 = assets_sorted[1]
        self.assertEqual(asset2['asset_name'], 'processed_iris.csv')
        self.assertEqual(asset2['asset_path'], 'data/output/processed_iris.csv')
        self.assertEqual(asset2['asset_type'], 'csv')
        self.assertEqual(asset2['source_dag'], self.dag_id)
        self.assertEqual(asset2['source_task'], 'process_data')
        self.assertEqual(asset2['discovery_type'], 'static')
        self.assertIn('discovery_timestamp', asset2)

    def test_discovery_does_not_depend_on_physical_file_existing(self):
        self.assertFalse(os.path.exists(os.path.join(self.temp_dir.name, 'input', 'iris.csv')))
        self.assertEqual(len(run_discovery()), 2)

if __name__ == '__main__':
    unittest.main()
