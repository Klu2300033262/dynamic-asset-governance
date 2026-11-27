import os
import sys
import argparse
import logging
import json
from datetime import datetime
from asset_registry.database import get_db_connection, init_db

# Configure logger
logging.basicConfig(level=logging.INFO)

def create_asset_snapshot(cur, asset_id, version, status, event_type, metadata):
    cur.execute("""
        INSERT INTO asset_versions (asset_id, version, status, event_type, metadata)
        VALUES (%s, %s, %s, %s, %s)
    """, (asset_id, version, status, event_type, json.dumps(metadata) if metadata else None))


def _lock_asset_name(cur, asset_name):
    cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 1))", (asset_name,))


def _snapshot_metadata(asset):
    return {field: asset.get(field) for field in
            ("asset_path", "asset_type", "source_dag", "source_task", "discovery_type")}


def register_asset(asset, enforce_source_ownership=False):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            _lock_asset_name(cur, asset['asset_name'])
            cur.execute("SELECT * FROM assets WHERE asset_name = %s FOR UPDATE;", (asset['asset_name'],))
            existing = cur.fetchone()

            if existing:
                if (enforce_source_ownership and existing['source_dag'] and
                        existing['source_dag'] != asset.get('source_dag')):
                    raise ValueError(
                        f"Asset '{asset['asset_name']}' is already registered to another DAG"
                    )
                changed = (
                    existing['asset_path'] != asset.get('asset_path') or
                    existing['asset_type'] != asset.get('asset_type') or
                    existing['source_dag'] != asset.get('source_dag') or
                    existing['source_task'] != asset.get('source_task') or
                    existing['discovery_type'] != asset.get('discovery_type')
                )
                status_changed = asset.get('status', existing['status']) != existing['status']

                new_version = existing['version']
                if changed or status_changed:
                    new_version += 1

                cur.execute("""
                    UPDATE assets
                    SET asset_path = %s,
                        asset_type = %s,
                        source_dag = %s,
                        source_task = %s,
                        discovery_type = %s,
                        status = %s,
                        version = %s,
                        updated_at = NOW()
                    WHERE asset_id = %s;
                """, (
                    asset.get('asset_path'),
                    asset.get('asset_type'),
                    asset.get('source_dag'),
                    asset.get('source_task'),
                    asset.get('discovery_type'),
                    asset.get('status', existing['status']),
                    new_version,
                    existing['asset_id']
                ))
                
                if changed or status_changed:
                    create_asset_snapshot(cur, existing['asset_id'], new_version,
                                          asset.get('status', existing['status']),
                                          "metadata_update" if changed else "status_update",
                                          _snapshot_metadata(asset))
                
                conn.commit()
                return existing['asset_id']
            else:
                cur.execute("""
                    INSERT INTO assets (asset_name, asset_path, asset_type, source_dag, source_task, discovery_type, status, version)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    RETURNING asset_id;
                """, (
                    asset['asset_name'],
                    asset.get('asset_path'),
                    asset.get('asset_type'),
                    asset.get('source_dag'),
                    asset.get('source_task'),
                    asset.get('discovery_type'),
                    asset.get('status', 'REGISTERED'),
                    1
                ))
                new_id = cur.fetchone()['asset_id']
                metadata = _snapshot_metadata(asset)
                create_asset_snapshot(cur, new_id, 1, asset.get('status', 'REGISTERED'), "registration", metadata)
                conn.commit()
                return new_id
    except Exception as e:
        conn.rollback()
        logging.error(f"Error in register_asset: {e}")
        raise
    finally:
        conn.close()

def get_asset(asset_name):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM assets WHERE asset_name = %s;", (asset_name,))
            return cur.fetchone()
    finally:
        conn.close()

def get_all_assets():
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM assets ORDER BY asset_name;")
            return cur.fetchall()
    finally:
        conn.close()

def update_asset_status(asset_name, status):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            _lock_asset_name(cur, asset_name)
            cur.execute("SELECT * FROM assets WHERE asset_name = %s FOR UPDATE", (asset_name,))
            asset = cur.fetchone()
            if not asset:
                raise ValueError(f"Asset '{asset_name}' not found")
            if asset['status'] != status:
                version = asset['version'] + 1
                cur.execute("UPDATE assets SET status = %s, version = %s, updated_at = NOW() WHERE asset_id = %s",
                            (status, version, asset['asset_id']))
                create_asset_snapshot(cur, asset['asset_id'], version, status, "status_update",
                                      _snapshot_metadata(asset))
            conn.commit()
    except Exception as e:
        conn.rollback()
        raise
    finally:
        conn.close()

def update_asset_version(asset_name, version):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            _lock_asset_name(cur, asset_name)
            cur.execute("SELECT * FROM assets WHERE asset_name = %s FOR UPDATE", (asset_name,))
            asset = cur.fetchone()
            if not asset:
                raise ValueError(f"Asset '{asset_name}' not found")
            if version != asset['version'] + 1:
                raise ValueError("A manual version must be exactly one greater than the current version")
            cur.execute("UPDATE assets SET version = %s, updated_at = NOW() WHERE asset_id = %s",
                        (version, asset['asset_id']))
            create_asset_snapshot(cur, asset['asset_id'], version, asset['status'], "manual_version",
                                  _snapshot_metadata(asset))
            conn.commit()
    except Exception as e:
        conn.rollback()
        raise
    finally:
        conn.close()

def register_runtime_event(event):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            _lock_asset_name(cur, event['asset_name'])
            cur.execute("SELECT asset_id FROM assets WHERE asset_name = %s FOR UPDATE;", (event['asset_name'],))
            row = cur.fetchone()
            if row:
                asset_id = row['asset_id']
            else:
                cur.execute("""
                    INSERT INTO assets (asset_name, status, version)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (asset_name) DO NOTHING
                    RETURNING asset_id;
                """, (event['asset_name'], 'REGISTERED', 1))
                row = cur.fetchone()
                if not row:
                    cur.execute("SELECT asset_id FROM assets WHERE asset_name = %s FOR UPDATE;", (event['asset_name'],))
                    row = cur.fetchone()
                else:
                    create_asset_snapshot(cur, row['asset_id'], 1, 'REGISTERED',
                                          "registration", _snapshot_metadata({}))
                asset_id = row['asset_id']

            event_key = event.get('event_key')
            if event_key:
                cur.execute("SELECT event_id FROM asset_events WHERE event_key = %s", (event_key,))
                existing = cur.fetchone()
                if existing:
                    return existing['event_id']

            event_time = event.get('event_time')
            if isinstance(event_time, str):
                event_time = datetime.fromisoformat(event_time.replace("Z", "+00:00"))
            elif not event_time:
                event_time = datetime.utcnow()

            cur.execute("""
                INSERT INTO asset_events (asset_id, dag_run_id, task_id, event_type, runtime_status, event_time, event_key, source_dag)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING event_id;
            """, (
                asset_id,
                event.get('dag_run_id'),
                event.get('task_id'),
                event.get('event_type', 'runtime'),
                event.get('runtime_status'),
                event_time,
                event_key,
                event.get('source_dag')
            ))
            event_id = cur.fetchone()['event_id']

            # Map status
            status_map = {
                'produced': 'PRODUCED',
                'failed': 'FAILED',
                'absent': 'MISSING',
                'no event': 'MISSING'
            }
            new_status = status_map.get(event.get('runtime_status'), 'REGISTERED')
            
            cur.execute("SELECT * FROM assets WHERE asset_id = %s;", (asset_id,))
            current_asset = cur.fetchone()
            
            if current_asset and current_asset['status'] != new_status:
                new_version = current_asset['version'] + 1
                cur.execute("UPDATE assets SET status = %s, version = %s, updated_at = NOW() WHERE asset_id = %s;", (new_status, new_version, asset_id))
                metadata = {
                    **_snapshot_metadata(current_asset),
                    "dag_run_id": event.get('dag_run_id'),
                    "task_id": event.get('task_id')
                }
                create_asset_snapshot(cur, asset_id, new_version, new_status, "runtime_event", metadata)

            conn.commit()
            return event_id
    except Exception as e:
        conn.rollback()
        logging.error(f"Error in register_runtime_event: {e}")
        raise
    finally:
        conn.close()

def get_asset_events(asset_name):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT ae.* FROM asset_events ae
                JOIN assets a ON ae.asset_id = a.asset_id
                WHERE a.asset_name = %s
                ORDER BY ae.event_time DESC;
            """, (asset_name,))
            return cur.fetchall()
    finally:
        conn.close()

def get_asset_versions(asset_name):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT av.* FROM asset_versions av
                JOIN assets a ON av.asset_id = a.asset_id
                WHERE a.asset_name = %s
                ORDER BY av.version DESC;
            """, (asset_name,))
            return cur.fetchall()
    finally:
        conn.close()

def get_asset_version(asset_name, version):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT av.* FROM asset_versions av
                JOIN assets a ON av.asset_id = a.asset_id
                WHERE a.asset_name = %s AND av.version = %s;
            """, (asset_name, version))
            return cur.fetchone()
    finally:
        conn.close()

def register_dependency(source_asset_name, target_asset_name, dependency_type='produces'):
    from lineage.lineage import check_circular_dependency
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 2))", ("asset_dependency_graph",))
            cur.execute("SELECT asset_id FROM assets WHERE asset_name = %s;", (source_asset_name,))
            s_row = cur.fetchone()
            source_id = s_row['asset_id'] if s_row else None

            cur.execute("SELECT asset_id FROM assets WHERE asset_name = %s;", (target_asset_name,))
            t_row = cur.fetchone()
            target_id = t_row['asset_id'] if t_row else None

            if not source_id or not target_id:
                return {"status": "MISSING_UPSTREAM" if not source_id else "INVALID", "dependency_id": None}

            if check_circular_dependency(source_id, target_id, conn):
                return {"status": "CIRCULAR_DEPENDENCY", "dependency_id": None}

            cur.execute("""
                INSERT INTO dependencies (source_asset_id, target_asset_id, dependency_type)
                VALUES (%s, %s, %s)
                ON CONFLICT (source_asset_id, target_asset_id) DO NOTHING
                RETURNING dependency_id;
            """, (source_id, target_id, dependency_type))
            row = cur.fetchone()

            if not row:
                cur.execute("""
                    SELECT dependency_type FROM dependencies
                    WHERE source_asset_id = %s AND target_asset_id = %s
                """, (source_id, target_id))
                existing = cur.fetchone()
                if existing and existing['dependency_type'] != dependency_type:
                    return {"status": "CONFLICTING_DEPENDENCY", "dependency_id": None}
                return {"status": "DUPLICATE_DEPENDENCY", "dependency_id": None}
            conn.commit()
            return {"status": "VALID", "dependency_id": row['dependency_id']}
    except Exception as e:
        conn.rollback()
        logging.error(f"Error in register_dependency: {e}")
        raise
    finally:
        conn.close()

def main():
    parser = argparse.ArgumentParser(description="Asset Registry CLI Operations.")
    parser.add_argument('--list', action='store_true', help="List all registered assets.")
    parser.add_argument('--asset', type=str, help="Get details of a specific asset by name.")
    parser.add_argument('--versions', action='store_true', help="List version history of an asset (used with --asset).")
    parser.add_argument('--version', type=int, help="Show a specific version of an asset (used with --asset).")
    args = parser.parse_args()

    if args.list:
        try:
            assets = get_all_assets()
            print("ASSET REGISTRY")
            print("==============")
            print()
            for idx, a in enumerate(assets, 1):
                print(f"{idx}. {a['asset_name']}")
                print(f"   Type: {a['asset_type'].upper() if a['asset_type'] else 'UNKNOWN'}")
                print(f"   Path: {a['asset_path'] if a['asset_path'] else 'UNKNOWN'}")
                print(f"   DAG: {a['source_dag'] if a['source_dag'] else 'UNKNOWN'}")
                print(f"   Task: {a['source_task'] if a['source_task'] else 'UNKNOWN'}")
                print(f"   Status: {a['status']}")
                print(f"   Version: {a['version']}")
                print()
        except Exception as e:
            print(f"Error querying asset registry: {e}")
            sys.exit(1)

    elif args.asset:
        try:
            asset = get_asset(args.asset)
            if not asset:
                print(f"Asset '{args.asset}' not found in registry.")
                sys.exit(1)
            print("ASSET DETAILS")
            print("=============")
            print(f"Name: {asset['asset_name']}")
            print(f"Type: {asset['asset_type']}")
            print(f"Path: {asset['asset_path']}")
            print(f"Source DAG: {asset['source_dag']}")
            print(f"Source Task: {asset['source_task']}")
            print(f"Status: {asset['status']}")
            print(f"Version: {asset['version']}")
            print(f"Created At: {asset['created_at']}")
            print(f"Updated At: {asset['updated_at']}")
            
            events = get_asset_events(args.asset)
            if events and not args.versions and not args.version:
                print("\nRuntime Events:")
                print("---------------")
                for e in events:
                    print(f"Run ID: {e['dag_run_id']}, Task: {e['task_id']}, Status: {e['runtime_status']}, Time: {e['event_time']}")
                    
            if args.versions:
                versions = get_asset_versions(args.asset)
                print("\nVersion History:")
                print("----------------")
                for v in versions:
                    print(f"Version: {v['version']}, Status: {v['status']}, Event: {v['event_type']}, Time: {v['created_at']}")
            
            if args.version:
                version_info = get_asset_version(args.asset, args.version)
                if version_info:
                    print(f"\nSnapshot v{args.version}:")
                    print("----------------")
                    print(f"Status: {version_info['status']}")
                    print(f"Event: {version_info['event_type']}")
                    print(f"Metadata: {json.dumps(version_info['metadata'], indent=2)}")
                    print(f"Time: {version_info['created_at']}")
                else:
                    print(f"\nVersion {args.version} not found.")
                    
        except Exception as e:
            print(f"Error querying asset details: {e}")
            sys.exit(1)
    else:
        parser.print_help()

if __name__ == '__main__':
    main()
