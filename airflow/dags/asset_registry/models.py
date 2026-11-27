class AssetModel:
    def __init__(self, asset_id, asset_name, asset_path, asset_type, source_dag, source_task, discovery_type, status, version, created_at, updated_at):
        self.asset_id = asset_id
        self.asset_name = asset_name
        self.asset_path = asset_path
        self.asset_type = asset_type
        self.source_dag = source_dag
        self.source_task = source_task
        self.discovery_type = discovery_type
        self.status = status
        self.version = version
        self.created_at = created_at
        self.updated_at = updated_at

    def to_dict(self):
        return {
            "asset_id": self.asset_id,
            "asset_name": self.asset_name,
            "asset_path": self.asset_path,
            "asset_type": self.asset_type,
            "source_dag": self.source_dag,
            "source_task": self.source_task,
            "discovery_type": self.discovery_type,
            "status": self.status,
            "version": self.version,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None
        }

class AssetEventModel:
    def __init__(self, event_id, asset_id, dag_run_id, task_id, event_type, runtime_status, event_time):
        self.event_id = event_id
        self.asset_id = asset_id
        self.dag_run_id = dag_run_id
        self.task_id = task_id
        self.event_type = event_type
        self.runtime_status = runtime_status
        self.event_time = event_time

    def to_dict(self):
        return {
            "event_id": self.event_id,
            "asset_id": self.asset_id,
            "dag_run_id": self.dag_run_id,
            "task_id": self.task_id,
            "event_type": self.event_type,
            "runtime_status": self.runtime_status,
            "event_time": self.event_time.isoformat() if self.event_time else None
        }

class DependencyModel:
    def __init__(self, dependency_id, source_asset_id, target_asset_id, dependency_type, created_at):
        self.dependency_id = dependency_id
        self.source_asset_id = source_asset_id
        self.target_asset_id = target_asset_id
        self.dependency_type = dependency_type
        self.created_at = created_at

    def to_dict(self):
        return {
            "dependency_id": self.dependency_id,
            "source_asset_id": self.source_asset_id,
            "target_asset_id": self.target_asset_id,
            "dependency_type": self.dependency_type,
            "created_at": self.created_at.isoformat() if self.created_at else None
        }
