import argparse
import sys
import logging

try:
    if sys.stdout.encoding.lower() != 'utf-8':
        sys.stdout.reconfigure(encoding='utf-8')
except Exception:
    pass

from asset_registry.database import get_db_connection

logging.basicConfig(level=logging.INFO)

def validate_dependencies(source_name, target_name):
    """
    Checks if both assets exist in the database.
    """
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT asset_id FROM assets WHERE asset_name = %s", (source_name,))
            s_row = cur.fetchone()
            cur.execute("SELECT asset_id FROM assets WHERE asset_name = %s", (target_name,))
            t_row = cur.fetchone()
            return s_row is not None and t_row is not None
    finally:
        conn.close()

def check_circular_dependency(source_id, target_id, conn):
    """
    BFS check to see if target_id eventually depends on source_id, 
    which would create a cycle if we added source_id -> target_id.
    """
    visited = set()
    queue = [target_id]
    with conn.cursor() as cur:
        while queue:
            current = queue.pop(0)
            if current == source_id:
                return True # Cycle detected
            visited.add(current)
            cur.execute("SELECT target_asset_id FROM dependencies WHERE source_asset_id = %s", (current,))
            for row in cur.fetchall():
                child = row['target_asset_id']
                if child not in visited:
                    queue.append(child)
    return False

def register_asset_dependency(source_name, target_name, dependency_type='depends_on'):
    """
    Registers a dependency from source_name -> target_name.
    Rejects invalid dependencies (missing assets) and circular dependencies.
    """
    from asset_registry.registry import register_dependency
    result = register_dependency(source_name, target_name, dependency_type)
    
    if result["status"] == "MISSING_UPSTREAM" or result["status"] == "INVALID":
        raise ValueError(f"Validation Failed: Invalid dependency. One or both assets do not exist.")
    if result["status"] == "CIRCULAR_DEPENDENCY":
        raise ValueError("CIRCULAR DEPENDENCY detected. Dependency rejected.")
    if result["status"] == "CONFLICTING_DEPENDENCY":
        raise ValueError("Conflicting dependency relationship rejected.")
    
    return result["dependency_id"]

def get_upstream_assets(asset_name):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT s.asset_name 
                FROM dependencies d
                JOIN assets t ON d.target_asset_id = t.asset_id
                JOIN assets s ON d.source_asset_id = s.asset_id
                WHERE t.asset_name = %s
            """, (asset_name,))
            return [row['asset_name'] for row in cur.fetchall()]
    finally:
        conn.close()

def get_downstream_assets(asset_name):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT t.asset_name 
                FROM dependencies d
                JOIN assets s ON d.source_asset_id = s.asset_id
                JOIN assets t ON d.target_asset_id = t.asset_id
                WHERE s.asset_name = %s
            """, (asset_name,))
            return [row['asset_name'] for row in cur.fetchall()]
    finally:
        conn.close()

def get_asset_lineage(asset_name):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                WITH RECURSIVE
                root AS (SELECT asset_id, asset_name, source_task, source_dag
                         FROM assets WHERE asset_name = %s),
                ancestors(id) AS (
                    SELECT d.source_asset_id FROM dependencies d JOIN root r ON d.target_asset_id = r.asset_id
                    UNION
                    SELECT d.source_asset_id FROM dependencies d JOIN ancestors a ON d.target_asset_id = a.id
                ),
                descendants(id) AS (
                    SELECT d.target_asset_id FROM dependencies d JOIN root r ON d.source_asset_id = r.asset_id
                    UNION
                    SELECT d.target_asset_id FROM dependencies d JOIN descendants a ON d.source_asset_id = a.id
                ),
                nodes(id) AS (
                    SELECT asset_id FROM root UNION SELECT id FROM ancestors UNION SELECT id FROM descendants
                )
                SELECT r.asset_name, r.source_task, r.source_dag,
                  ARRAY(SELECT a.asset_name FROM dependencies d JOIN assets a ON a.asset_id = d.source_asset_id
                        WHERE d.target_asset_id = r.asset_id ORDER BY a.asset_name) AS upstream,
                  ARRAY(SELECT a.asset_name FROM dependencies d JOIN assets a ON a.asset_id = d.target_asset_id
                        WHERE d.source_asset_id = r.asset_id ORDER BY a.asset_name) AS downstream,
                  ARRAY(SELECT a.asset_name FROM assets a JOIN ancestors x ON x.id = a.asset_id
                        WHERE a.asset_id <> r.asset_id ORDER BY a.asset_name) AS upstream_transitive,
                  ARRAY(SELECT a.asset_name FROM assets a JOIN descendants x ON x.id = a.asset_id
                        WHERE a.asset_id <> r.asset_id ORDER BY a.asset_name) AS downstream_transitive,
                  (SELECT COALESCE(json_agg(json_build_object(
                      'source', s.asset_name, 'target', t.asset_name, 'dependency_type', d.dependency_type
                   ) ORDER BY s.asset_name, t.asset_name), '[]'::json)
                   FROM dependencies d
                   JOIN assets s ON s.asset_id = d.source_asset_id
                   JOIN assets t ON t.asset_id = d.target_asset_id
                   WHERE d.source_asset_id IN (SELECT id FROM nodes)
                     AND d.target_asset_id IN (SELECT id FROM nodes)) AS edges
                FROM root r
            """, (asset_name,))
            result = cur.fetchone()
            return dict(result) if result else None
    finally:
        conn.close()

def get_lineage_graph():
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT asset_id, asset_name, source_dag, source_task, discovery_type,
                       status, version, created_at, updated_at
                FROM assets ORDER BY asset_name
            """)
            nodes = [dict(row) for row in cur.fetchall()]
            cur.execute("""
                SELECT d.dependency_id, s.asset_name AS source, t.asset_name AS target,
                       d.dependency_type
                FROM dependencies d
                JOIN assets s ON s.asset_id = d.source_asset_id
                JOIN assets t ON t.asset_id = d.target_asset_id
                ORDER BY s.asset_name, t.asset_name
            """)
            edges = [dict(row) for row in cur.fetchall()]
            return {"nodes": nodes, "edges": edges}
    finally:
        conn.close()

def build_lineage_graph():
    """Print the registry's assets and all dependency edges."""
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM assets ORDER BY asset_name")
            assets = cur.fetchall()
            
            cur.execute("""
                SELECT s.asset_name as source, t.asset_name as target, d.dependency_type
                FROM dependencies d
                JOIN assets s ON d.source_asset_id = s.asset_id
                JOIN assets t ON d.target_asset_id = t.asset_id
                ORDER BY s.asset_name, t.asset_name
            """)
            deps = cur.fetchall()
    finally:
        conn.close()
        
    if not assets:
        print("No assets found in registry.")
        return

    print("ASSETS")
    for asset in assets:
        print(f"{asset['asset_name']} ({asset.get('source_dag') or 'unknown DAG'} / "
              f"{asset.get('source_task') or 'unknown task'})")
    print("\nDEPENDENCIES")
    for dependency in deps:
        print(f"{dependency['source']} -> {dependency['target']} ({dependency['dependency_type']})")


def main():
    parser = argparse.ArgumentParser(description="Asset Lineage CLI")
    parser.add_argument('--asset', type=str, help="View complete lineage for a specific asset")
    parser.add_argument('--upstream', type=str, help="View upstream assets for a specific asset")
    parser.add_argument('--downstream', type=str, help="View downstream assets for a specific asset")
    parser.add_argument('--graph', action='store_true', help="View the complete lineage graph")
    
    args = parser.parse_args()

    if args.asset:
        lineage = get_asset_lineage(args.asset)
        if not lineage:
            print(f"Error: Asset '{args.asset}' not found.")
            sys.exit(1)
            
        print("ASSET LINEAGE")
        print("=============\n")
        print(f"Asset:\n{lineage['asset_name']}\n")
        
        up = lineage['upstream'][0] if lineage['upstream'] else "None"
        print(f"Upstream:\n{up}\n")
        
        print(f"Created by:\n{lineage['source_task']}\n")
        print(f"DAG:\n{lineage['source_dag']}\n")
        
        down = lineage['downstream'][0] if lineage['downstream'] else "None"
        print(f"Downstream:\n{down}")

    elif args.upstream:
        assets = get_upstream_assets(args.upstream)
        print("UPSTREAM ASSETS")
        print("===============\n")
        if not assets:
            print(f"{args.upstream} has no upstream assets.")
        for a in assets:
            print(f"{args.upstream}")
            print("        ↑")
            print(f"{a}")

    elif args.downstream:
        assets = get_downstream_assets(args.downstream)
        print("DOWNSTREAM ASSETS")
        print("=================\n")
        if not assets:
            print(f"{args.downstream} has no downstream assets.")
        for a in assets:
            print(f"{args.downstream}")
            print("        ↓")
            print(f"{a}")

    elif args.graph:
        build_lineage_graph()
        
    else:
        parser.print_help()

if __name__ == '__main__':
    main()
