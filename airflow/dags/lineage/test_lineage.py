import unittest
from io import StringIO
from unittest.mock import patch, MagicMock
from lineage.lineage import (
    register_asset_dependency,
    get_upstream_assets,
    get_downstream_assets,
    get_asset_lineage,
    validate_dependencies,
    build_lineage_graph
)

class TestLineage(unittest.TestCase):
    def setUp(self):
        self.mock_conn = MagicMock()
        self.mock_cur = MagicMock()
        self.mock_conn.cursor.return_value.__enter__.return_value = self.mock_cur

    @patch('lineage.lineage.get_db_connection')
    @patch('asset_registry.registry.get_db_connection')
    def test_valid_dependency_registration(self, mock_reg_conn, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        mock_reg_conn.return_value = self.mock_conn
        
        # Mock source (id=1) and target (id=2) exist
        self.mock_cur.fetchone.side_effect = [
            {"asset_id": 1},  # Source
            {"asset_id": 2},  # Target
            {"dependency_id": 100} # Insert result
        ]
        
        # Mock no circular dependency
        self.mock_cur.fetchall.return_value = []

        dep_id = register_asset_dependency("asset_a", "asset_b")
        self.assertEqual(dep_id, 100)
        
        insert_calls = [call for call in self.mock_cur.execute.call_args_list if "INSERT INTO dependencies" in call[0][0]]
        self.assertEqual(len(insert_calls), 1)

    @patch('lineage.lineage.get_db_connection')
    @patch('asset_registry.registry.get_db_connection')
    def test_invalid_dependency_rejected(self, mock_reg_conn, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        mock_reg_conn.return_value = self.mock_conn
        
        # Mock target doesn't exist
        self.mock_cur.fetchone.side_effect = [{"asset_id": 1}, None]
        
        with self.assertRaisesRegex(ValueError, "Validation Failed"):
            register_asset_dependency("asset_a", "missing_asset")

    @patch('lineage.lineage.get_db_connection')
    @patch('asset_registry.registry.get_db_connection')
    def test_circular_dependency_detected(self, mock_reg_conn, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        mock_reg_conn.return_value = self.mock_conn
        
        # Trying to insert B -> A
        self.mock_cur.fetchone.side_effect = [{"asset_id": 2}, {"asset_id": 1}]
        
        # Mock that 1 already depends on 2 (A -> B)
        self.mock_cur.fetchall.return_value = [{"target_asset_id": 2}]
        
        with self.assertRaisesRegex(ValueError, "CIRCULAR DEPENDENCY"):
            register_asset_dependency("asset_b", "asset_a")

    @patch('lineage.lineage.get_db_connection')
    def test_upstream_query(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        self.mock_cur.fetchall.return_value = [{"asset_name": "asset_a"}]
        
        up = get_upstream_assets("asset_b")
        self.assertEqual(up, ["asset_a"])

    @patch('lineage.lineage.get_db_connection')
    def test_downstream_query(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        self.mock_cur.fetchall.return_value = [{"asset_name": "asset_b"}]
        
        down = get_downstream_assets("asset_a")
        self.assertEqual(down, ["asset_b"])

    @patch('lineage.lineage.get_db_connection')
    def test_lineage_returns_direct_transitive_and_edges(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        expected = {"asset_name": "a", "source_dag": "dag", "source_task": "task",
                    "upstream": [], "downstream": ["b", "c"], "upstream_transitive": [],
                    "downstream_transitive": ["b", "c", "d"],
                    "edges": [{"source": "a", "target": "b", "dependency_type": "depends_on"}]}
        self.mock_cur.fetchone.return_value = expected
        self.assertEqual(get_asset_lineage("a"), expected)
        self.assertEqual(self.mock_cur.execute.call_count, 1)

    @patch('lineage.lineage.get_db_connection')
    def test_missing_lineage_asset(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        self.mock_cur.fetchone.return_value = None
        self.assertIsNone(get_asset_lineage("missing"))

    @patch('lineage.lineage.get_db_connection')
    def test_lineage_graph_includes_all_branches(self, mock_get_conn):
        mock_get_conn.return_value = self.mock_conn
        self.mock_cur.fetchall.side_effect = [
            [{"asset_name": "asset_a", "source_task": "task_a"},
             {"asset_name": "asset_b", "source_task": "task_b"},
             {"asset_name": "asset_c", "source_task": "task_c"}],
            [{"source": "asset_a", "target": "asset_b", "dependency_type": "depends_on"},
             {"source": "asset_a", "target": "asset_c", "dependency_type": "depends_on"}]
        ]
        with patch('sys.stdout', new_callable=StringIO) as output:
            build_lineage_graph()
        self.assertIn("asset_a -> asset_b (depends_on)", output.getvalue())
        self.assertIn("asset_a -> asset_c (depends_on)", output.getvalue())

if __name__ == '__main__':
    unittest.main()
