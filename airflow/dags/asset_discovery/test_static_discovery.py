import os
import unittest
import shutil
from airflow.models import DagBag
from asset_discovery.static_discovery import run_discovery

class TestStaticAssetDiscovery(unittest.TestCase):
    def setUp(self):
        self.dag_folder = os.environ.get('AIRFLOW__CORE__DAGS_FOLDER', '/opt/airflow/dags')
        self.dagbag = DagBag(dag_folder=self.dag_folder, include_examples=False)
        self.dag_id = 'dynamic_asset_demo_pipeline'
        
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
        self.assertEqual(asset1['asset_name'], 'customer_data.csv')
        self.assertEqual(asset1['asset_path'], 'data/input/customer_data.csv')
        self.assertEqual(asset1['asset_type'], 'csv')
        self.assertEqual(asset1['source_dag'], self.dag_id)
        self.assertEqual(asset1['source_task'], 'generate_data')
        self.assertEqual(asset1['discovery_type'], 'static')
        self.assertIn('discovery_timestamp', asset1)
        
        asset2 = assets_sorted[1]
        self.assertEqual(asset2['asset_name'], 'processed_customer_data.csv')
        self.assertEqual(asset2['asset_path'], 'data/output/processed_customer_data.csv')
        self.assertEqual(asset2['asset_type'], 'csv')
        self.assertEqual(asset2['source_dag'], self.dag_id)
        self.assertEqual(asset2['source_task'], 'process_data')
        self.assertEqual(asset2['discovery_type'], 'static')
        self.assertIn('discovery_timestamp', asset2)

    def test_discovery_does_not_depend_on_physical_file_existing(self):
        # TEST 8: Discovery does not depend on the physical file existing
        # Temporarily hide/rename data folders inside the mount if they exist
        base_data_dir = '/opt/airflow/data'
        if not os.path.exists(base_data_dir):
            base_data_dir = './data'
            
        input_dir = os.path.join(base_data_dir, 'input')
        output_dir = os.path.join(base_data_dir, 'output')
        
        input_backup = input_dir + '_backup_temp'
        output_backup = output_dir + '_backup_temp'
        
        input_existed = os.path.exists(input_dir)
        output_existed = os.path.exists(output_dir)
        
        if input_existed:
            shutil.move(input_dir, input_backup)
        if output_existed:
            shutil.move(output_dir, output_backup)
            
        try:
            # Verify files are temporarily gone
            self.assertFalse(os.path.exists(os.path.join(input_dir, 'customer_data.csv')), "Input file should be temporarily gone.")
            self.assertFalse(os.path.exists(os.path.join(output_dir, 'processed_customer_data.csv')), "Output file should be temporarily gone.")
            
            # Run discovery
            assets = run_discovery()
            
            # Verify assets are still discovered!
            self.assertEqual(len(assets), 2, "Assets should be discovered even if the physical files do not exist.")
            
        finally:
            # Restore the directories
            if input_existed:
                if os.path.exists(input_dir):
                    shutil.rmtree(input_dir)
                shutil.move(input_backup, input_dir)
            if output_existed:
                if os.path.exists(output_dir):
                    shutil.rmtree(output_dir)
                shutil.move(output_backup, output_dir)

if __name__ == '__main__':
    unittest.main()
