# Dynamic Asset Registration and Dataset-Triggered Pipeline Governance Platform

A two-semester capstone project.

## Local configuration

Set `REGISTRY_DB_PASSWORD` in an ignored, access-restricted `.env` file before
running Docker Compose. Use the existing PostgreSQL password when reusing an
initialized registry volume: changing the environment variable alone does not
change the database user's password. Never commit the `.env` file. Compose
keeps PostgreSQL, Airflow and the API bound to localhost and runs an additive
registry initialization/migration service before starting Airflow and the API.
For local Python processes, supply the same secret as
`ASSET_REGISTRY_DB_PASSWORD`.

### Starting locally

1. Install Docker Desktop with Compose and start Docker.
2. Create an access-restricted, untracked `.env` in the project root containing
   `REGISTRY_DB_PASSWORD=<your-local-password>`. For an existing registry
   volume, this must be the current PostgreSQL password.
3. Run `docker compose up -d --build`. Registry initialization waits for a
   healthy PostgreSQL service and applies additive schema changes. The
   `airflow_metadata` and `postgres_data` volumes persist across restarts.
   Compose health checks verify PostgreSQL readiness and HTTP liveness for
   Airflow and the API; HTTP liveness alone does not prove scheduler progress.
4. Open Airflow at `http://localhost:8085` and the registry API at
   `http://localhost:8000`. Configure an Airflow user using Airflow's supported
   user-management commands; registry endpoints require that user's Basic
   authentication. Registration requires the Airflow Admin role.
5. Open the operations dashboard at `http://localhost:3000` and sign in with
   the same Airflow account. The dashboard is served through a same-origin
   session backend; it does not persist credentials in browser storage.
6. To discover the demo DAG's assets, run
   `docker compose exec airflow python /opt/airflow/dags/asset_discovery/static_discovery.py`.

The required Compose variable is `REGISTRY_DB_PASSWORD`. Optional variables
include `ASSET_RUNTIME_REPLAY_INTERVAL_MINUTES` (positive integer, default
`1`) and `ASSET_RECONCILIATION_INTERVAL_MINUTES` (default `15`; `0` disables
that scheduler-state check). Local Python registry clients must set
`ASSET_REGISTRY_DB_PASSWORD`; `ASSET_REGISTRY_DB_HOST`, `ASSET_REGISTRY_DB_PORT`,
`ASSET_REGISTRY_DB_NAME`, and `ASSET_REGISTRY_DB_USER` override connection
defaults. For API test clients, set `REGISTRY_API_URL`,
`REGISTRY_API_USERNAME`, and `REGISTRY_API_PASSWORD`. Do not commit credentials.

The Airflow data bind mount stores the runtime outbox at
`data/discovery/runtime_outbox.sqlite3`. Each event is committed there before
delivery; the `runtime_event_replay` DAG retries pending events periodically,
and PostgreSQL event keys prevent duplicate event rows. Keep this database and
its SQLite journal files when backing up the data mount. A failed callback or
replay is logged; inspect the replay DAG and the outbox when failures persist.
If `runtime_assets.json` is corrupt, delivery remains pending and the file is
left unchanged. Preserve a copy and restore a verified history before replay;
do not replace it with an empty file if historical data is needed. The outbox
does not protect against loss of the data mount itself.

### Source control prerequisite

The working tree currently contains untracked essential implementation files.
Before sharing or cloning this setup, review and add the needed files under
`airflow/dags/asset_registry`, `airflow/dags/scheduling`, `airflow/dags/lineage`,
and `airflow/dags/repair`, the downstream and replay DAGs,
`airflow/dags/scheduler_state_reconciliation.py`,
`airflow/dags/.airflowignore`, `airflow/Dockerfile.api`, and
`airflow/api-requirements.txt`, together with the root `.dockerignore`.
The demo also requires `data/input/iris.csv`;
include it if distribution is permitted or supply it separately before running.
Do not add `.env`, databases, logs, or generated
discovery data. Until these files are tracked, a clean Git clone alone is not a
reproducible checkout.

---

## STAGE 1 — BASIC AIRFLOW PIPELINE
*Completed successfully.* Sets up a minimal Dockerized Apache Airflow environment (SQLite standalone) running a 4-task sequential data-processing pipeline.

---

## STAGE 2 — STATIC ASSET DISCOVERY

### 1. What Static Asset Discovery Means
Static asset discovery analyzes the Airflow DAG definition *before* runtime execution. It identifies expected or declared input/output data assets that are hardcoded or configured in the workflow definition. 

### 2. How It Works
We attach explicit custom metadata (`static_assets`) to task instances in the DAG file ([dynamic_asset_demo_pipeline.py](file:///c:/dynamic-asset-governance/airflow/dags/dynamic_asset_demo_pipeline.py)). The static discovery module uses Airflow's `DagBag` to parse and load the DAG without executing any task runs, inspecting each task for this custom metadata.

### 3. Discovered Assets
The discovery module extracts two static assets from `dynamic_asset_demo_pipeline`:
1. **iris.csv** (produced by `generate_data` task)
2. **processed_iris.csv** (produced by `process_data` task)

### 4. How to Run Discovery
Run the static discovery module inside the running Airflow container:
```powershell
docker exec dynamic-asset-governance-airflow-1 python /opt/airflow/dags/asset_discovery/static_discovery.py
```
To select another DAG with `static_assets` task declarations, append
`--dag-id YOUR_DAG_ID`. DAG parsing and registry failures are reported as
errors.

To run the automated tests verifying the static discovery mechanism:
```powershell
docker exec dynamic-asset-governance-airflow-1 python /opt/airflow/dags/asset_discovery/test_static_discovery.py
```

### 5. Output JSON Storage
The structured asset definitions are saved to:
* **Host Path**: `data/discovery/static_assets.json`
* **Container Path**: `/opt/airflow/data/discovery/static_assets.json`

The `dags` object preserves each DAG's latest discovered assets. The top-level
`dag_id` and `assets` fields remain for older consumers and prefer the demo DAG
when it is present. Concurrent writers use a lock and atomic replacement.
Registry asset names are global: discovery rejects an asset already owned by a
different DAG instead of silently changing its registered source. Assign
distinct names when different DAGs produce different assets.

### PostgreSQL registry reconciliation

An Airflow Admin can call `POST /registry/reconciliations` with JSON
`{"dag_id": "...", "dag_run_id": "..."}`. Authenticated users can call
`GET /registry/reconciliations?dag_id=...&dag_run_id=...` for the
PostgreSQL-backed history. The comparison uses the latest static declarations,
the runtime discovery for that DAG/run, and a single PostgreSQL registry
snapshot. `STALE` means a static asset is still attributed to the DAG in the
registry but is no longer declared; it is not a time-based freshness check.
Missing runtime history and old registry events without source-DAG metadata
are marked `VERIFICATION_REQUIRED`, not attributed to an assumed DAG.
Identical consecutive checks reuse the same history record; changed evidence
creates a new record. Static declarations are current, not a historical
snapshot of what was declared when an old run executed.

Asset snapshots are created transactionally for registrations, metadata
changes, status changes, and explicit next-version updates. Concurrent
registry writers serialize per asset. PostgreSQL rejects updates and deletes
of snapshot rows, including cascading deletion through an asset; no historical
rows are rewritten by the migration. `GET /assets/{asset_name}/versions`
requires authentication. Manual version updates must be exactly the next
version and create a snapshot. Older data may contain snapshot gaps created
before this behavior was added; missing historical snapshots are not inferred.
Authenticated users can inspect `GET /assets/{asset_name}/version-integrity`
for missing versions and out-of-range snapshots. An Airflow Admin can append an
assessment with `POST /assets/{asset_name}/version-gaps/{version}/assessments`;
the JSON body contains `assessment` (`REVIEW_REQUIRED`, `RECOVERABLE`, or
`PERMANENTLY_UNAVAILABLE`) and a nonempty `evidence` description. The
corresponding GET endpoint returns the immutable assessment history and
assessor identity. These classifications are operator attestations, not
automatic proof of recoverability or loss. `RECOVERABLE` should cite a
verified authoritative source; `PERMANENTLY_UNAVAILABLE` should be used only
after an appropriately documented investigation. Assessments never create,
modify, or reconstruct snapshots. An unassessed gap remains `REVIEW_REQUIRED`.

Automatic activation validation uses the recorded source DAG and source run
for every asset declared in a consumer's `consumes_assets` list and every
registered upstream of that consumer's assets. Missing or failed events
block activation. Assets from different source DAGs are not correlated by
matching run ID alone: they return `VERIFICATION_REQUIRED`. Historical events
without source-DAG metadata also require verification. The two-argument
`validate_activation` call remains a legacy global-status diagnostic; callers
that activate a DAG must provide the source run ID. Dependency additions are
serialized to prevent concurrent cycle creation, and duplicate edges with
conflicting types are rejected.

`GET /assets/{asset_name}/lineage` keeps `upstream` and `downstream` as direct
neighbors and also returns `upstream_transitive`, `downstream_transitive`, and
the reachable dependency `edges`. The lineage response is read from one
PostgreSQL statement snapshot and supports branches and converging paths.

### 6. Difference from Runtime Discovery
* **Static Discovery**: Parses only the source code and configuration to determine the *intent* of what files *should* exist or be created. It does not look at the actual filesystem or verify that files exist. Even if no files exist, discovery succeeds.
* **Runtime Discovery** *(Stage 3)*: Tracks and logs what actually occurred during a specific DAG run, creating a historical record of executions.

---

## STAGE 3 — RUNTIME ASSET DISCOVERY

### 1. What Runtime Asset Discovery Means
Runtime asset discovery observes and records the assets that are actually produced or processed during the execution of a DAG run.

### 2. How It Differs from Static Asset Discovery
* **Static**: What assets *should* be produced based on DAG/code configuration (e.g., `"processed_customer_data.csv"` is expected).
* **Runtime**: What assets *were actually* produced during execution run X (e.g., `"processed_customer_data.csv"` was actually produced by `process_data` during DAG run X).

### 3. How Runtime Assets are Captured
We use Airflow-native `on_success_callback` and `on_failure_callback` hooks attached to the operators. When tasks complete, these callbacks invoke a logger that collects contextual execution information (DAG ID, Run ID, Task ID, execution date, and status) and writes them to a JSON file.

### 4. What Information is Stored
Each record includes:
- `asset_name` and `asset_path`
- `source_dag` and `source_task`
- `dag_run_id` (important for distinguishing different runs of the same DAG)
- `execution_timestamp`
- `runtime_status` (e.g., `produced` or `failed`)
- `discovery_type = "runtime"`

### 5. What Happens When a Task Fails
If a task fails (such as `process_data` failing), the corresponding asset is logged with a `runtime_status` of `"failed"`. It is NOT falsely marked as `"produced"`.

### 6. Where runtime_assets.json is Stored
* **Host Path**: `data/discovery/runtime_assets.json`
* **Container Path**: `/opt/airflow/data/discovery/runtime_assets.json`

### 7. Why DAG Run ID is Important
It uniquely identifies a specific execution of a DAG. Keeping run IDs separate is essential for retaining a history of multiple runs, which later stages will use to detect missed activations and perform reconciliation.

### 8. How to Run Runtime Tests & Reports
To run the automated tests:
```powershell
docker exec dynamic-asset-governance-airflow-1 python /opt/airflow/dags/asset_discovery/test_runtime_discovery.py
```

To print the comparison report showing static expected assets vs runtime observed assets:
```powershell
docker exec -e PYTHONPATH=/opt/airflow/dags dynamic-asset-governance-airflow-1 python -c "from asset_discovery.runtime_discovery import print_comparison_report; print_comparison_report()"
```

---

## STAGE 4 — EVENT-DRIVEN ASSET RECONCILIATION

### 1. What Stage 4 Does
Stage 4 builds the asset reconciliation system. It compares the static expected assets declared by a DAG against the runtime events observed and logged for a specific DAG Run ID.

### 2. Why Reconciliation is Needed
A pipeline is not successful just because the DAG completes or some files are on disk. We must verify that the *exact* assets expected by the static configuration were successfully produced in the specific run. Reconciliation detects when expected assets are missing or failed, helping maintain data integrity and governance.

### 3. Asset Reconciliation States
- **`CONSISTENT`**: The expected asset was successfully produced (`runtime_status: "produced"`) during the specified DAG run.
- **`FAILED`**: The expected asset has a runtime event showing failure (`runtime_status: "failed"`) during the specified DAG run.
- **`MISSING`**: The expected asset has no recorded runtime event (`runtime_status: "no event"`) for the specified DAG run (either because the task was skipped/did not execute, or because the DAG Run ID does not exist).

### 4. Overall Reconciliation Status
- **`CONSISTENT`**: Every static expected asset is `CONSISTENT`.
- **`INCONSISTENT`**: One or more expected assets are `FAILED` or `MISSING`.

### 5. How to Run Reconciliation
You can run the reconciliation script for a specific DAG Run ID:
```powershell
python airflow/dags/asset_discovery/reconciliation.py --run-id "<DAG_RUN_ID>"
```
Or inside the Docker container:
```powershell
docker exec dynamic-asset-governance-airflow-1 python /opt/airflow/dags/asset_discovery/reconciliation.py --run-id "<DAG_RUN_ID>"
```

### 6. Example Output
For an inconsistent run:
```text
ASSET RECONCILIATION
====================

DAG Run:
manual__2026-08-18T02:48:47+00:00

customer_data.csv
Expected: YES
Runtime: produced
Status: CONSISTENT

processed_customer_data.csv
Expected: YES
Runtime: failed
Status: FAILED

Overall Status: INCONSISTENT
```

### 7. JSON Output Storage
Reconciliation results are automatically written to a structured JSON file at:
`data/discovery/reconciliation_results.json`

### 8. Running Automated Tests
To run all tests (including Stage 4 unit tests and regressions):
```powershell
python -m unittest discover -s airflow/dags -p "test_*.py"
```

---

## STAGE 5 — CENTRAL ASSET REGISTRY

### 1. Why the Asset Registry is Needed
To support complex platform functionalities (like dataset-triggered pipelines and dashboards), we need a centralized database that tracks metadata for all discovered assets, their history of executions (events), and their relationships (dependencies), moving away from isolated local JSON file storage.

### 2. PostgreSQL's Role
PostgreSQL acts as our central metadata repository. It provides structured schema support, transaction safety, and persistent storage that is shared across Airflow tasks, the API, and background processes.

### 3. Database Schema
- **`assets` Table**: Stores the master registry of all discovered assets. Includes:
  - `asset_id` (PK)
  - `asset_name` (e.g. `customer_data.csv`)
  - `asset_path`, `asset_type`, `source_dag`, `source_task`, `discovery_type`
  - `status` (`REGISTERED`, `PRODUCED`, `FAILED`, `MISSING`)
  - `version` (incremented automatically only when the asset structure/definition changes)
  - `created_at`, `updated_at`
- **`asset_events` Table**: Tracks runtime logs and history of executions:
  - `event_id` (PK)
  - `asset_id` (FK linked to `assets`)
  - `dag_run_id`, `task_id`, `event_type`, `runtime_status`, `event_time`
- **`dependencies` Table**: Stores relationships between source and target assets (to be used for lineage in later stages):
  - `dependency_id` (PK)
  - `source_asset_id` (FK linked to `assets`)
  - `target_asset_id` (FK linked to `assets`)
  - `dependency_type`

### 4. System Architecture

#### Static Feed:
```text
Static Discovery ──> Register Assets (PostgreSQL)
```

#### Runtime Feed:
```text
Airflow DAG Run ──> Runtime Callback ──> Log Asset Event (PostgreSQL) ──> Update Asset Status
```

#### Exposing Metadata:
```text
             STATIC DISCOVERY
                    │
                    ▼
             ASSET REGISTRY
              PostgreSQL
                    │
       ┌────────────┼────────────┐
       ▼            ▼            ▼
    Assets     Asset Events   Dependencies
       │            │            │
       └────────────┼────────────┘
                    ▼
              FastAPI API
                    │
                    ▼
          Registry / CLI
```

### 5. Running the Registry CLI
To view all registered assets:
```powershell
python airflow/dags/asset_registry/registry.py --list
```
To view detailed history/events for one asset:
```powershell
python airflow/dags/asset_registry/registry.py --asset customer_data.csv
```

### 6. FastAPI Service Endpoints
Start the separate API service, which connects to the existing PostgreSQL registry:
```powershell
docker compose up -d --build api
```
The API is available at `http://localhost:8000` and interactive documentation at
`http://localhost:8000/docs`. The container uses the Airflow base image because
repair candidate discovery loads the existing DAG definitions. Its DAG files
are mounted read-only; the separate initialization service applies additive
schema changes without replacing the registry. Registry endpoints require
Airflow HTTP Basic credentials. `POST /assets` additionally requires the Airflow
Admin role.
Repair execution (`POST /repairs/execute`) accepts an authenticated, durable
request. Callers must provide their own Airflow HTTP Basic credentials and hold
the Airflow Admin role. A scheduled Airflow-local worker verifies the source,
dependency and downstream runs before executing the repair. Only missed
activations with a produced asset event and no existing trigger event are
eligible. Requests for the same asset, DAG and source run are idempotent.
The API is bound to localhost; use TLS or a trusted encrypted proxy if exposing
the API or Airflow across an untrusted network, since Basic credentials otherwise
travel without transport encryption.

Scheduler-state reconciliation is available through authenticated
`POST /repairs/reconcile`, using the same JSON fields and Airflow credentials
as repair execution. Its REST-only observations are returned as
`preliminary_state`; the authoritative `state` is `VERIFICATION_REQUIRED`
and `repair_eligible` is false. Use the indicated asynchronous request endpoint
to verify source readiness, registry state and historical dispositions using
Airflow-local metadata before acting.

`GET /repairs` requires Airflow Basic credentials and returns the verified
`candidates` list and any `verification_required_activations`.
If a potentially matching DagRun has incomplete source metadata, reconciliation
returns `VERIFICATION_REQUIRED` and repair execution refuses to
create a run. A failed unidentified run is also ambiguous, not a missed
activation. Unidentified historical runs may therefore block otherwise valid
repairs until an operator resolves the missing evidence; the system does not
guess which source event they belong to.

The `scheduler_state_reconciliation` Airflow DAG also performs periodic checks
against Airflow metadata and registry trigger, repair, and candidate records.
It logs individual results and a `SCHEDULER_RECONCILIATION_SUMMARY`, and records
changes in append-only PostgreSQL reconciliation history; it never creates
repairs. Authenticated `GET /scheduler/reconciliation-findings` retrieves
history for the required `asset_name`, `target_dag_id`, and `source_run_id`
query parameters, with an optional `limit` up to 100. Identical consecutive
findings reuse the latest record. The Airflow-local periodic check can exclude
an explicitly reviewed historical run only when the Stage 11 future-source
proof is satisfied. The REST on-demand repair check remains conservative and
does not yet use that local proof. For a fresh Airflow-local result, submit
authenticated `POST /scheduler/reconciliation-requests` with `asset_name`,
`target_dag_id`, and `source_run_id`; poll
`GET /scheduler/reconciliation-requests/{request_id}` for `PENDING`,
`COMPLETED`, or `FAILED`. The scheduled `scheduler_reconciliation_requests`
DAG processes requests using its own Airflow-local metadata access, without
storing user credentials. A completed request links to its persisted finding;
failed requests expose a generic error and details remain in Airflow task
logs. The worker's default interval is one minute and is controlled by the
Airflow environment variable `ASSET_RECONCILIATION_REQUEST_INTERVAL_MINUTES`.
The periodic sweep's default interval is 15 minutes.
Set `ASSET_RECONCILIATION_INTERVAL_MINUTES` in the Compose environment before
recreating Airflow to use a positive interval, or `0` to disable scheduling
(on-demand reconciliation remains available). The DAG has no catchup and
allows one active run. Periodic checks and repair requests use current
snapshots; a concurrently created out-of-band Airflow run is not serialized
with repair requests and requires operational coordination.

For example, this prompts for the Airflow user's password without putting it
in the command:
```powershell
curl.exe -u YOUR_AIRFLOW_USER -X POST http://localhost:8000/repairs/execute `
  -H "Content-Type: application/json" `
  -d '{\"asset_name\":\"iris.csv\",\"target_dag_id\":\"downstream_processing_pipeline\",\"source_run_id\":\"YOUR_SOURCE_RUN_ID\"}'
```
The request returns `REQUESTED`; poll `GET /repairs/{repair_id}` and
`GET /repairs/{repair_id}/history` for progress. `REPAIR_SUBMITTED` means the
deterministic DagRun was created or confirmed. `REPAIRED` is recorded only
after the worker observes its successful Airflow execution; failed executions
are recorded as `FAILED`. Repeating a request returns the same repair record.
Older repair records without `requested_by` predate this lifecycle: their
`REPAIRED` status meant submission, not verified execution. Direct legacy CLI
and programmatic execution is disabled; use the authenticated Admin API above.
Repair responses expose `execution_verified` and `legacy_submission_only` so
older submission-only records cannot be mistaken for verified successes.
Candidate discovery uses one DAG-definition snapshot per scan rather than
reparsing the DAG directory once for each asset.

### Operational monitoring (partial; live verification pending)

The `operational_monitoring` DAG records observations and maintains deduplicated
alerts in PostgreSQL. It checks scheduler heartbeat, selected Airflow task
progress, DAG import errors, the runtime outbox, FastAPI liveness, pending
reconciliation requests, repair execution, trigger failures, and the latest
scheduler reconciliation findings. These checks are observational and do not
execute repairs. Alert acknowledgement requires an Airflow Admin, Airflow
Operator, or a separately granted registry Operator membership. Registry
Operator membership does not grant any additional Airflow permissions.

Authenticated endpoints are `GET /monitoring/health`,
`GET /monitoring/observations`, `GET /monitoring/alerts` (use
`active_only=false` for resolved alerts), `GET /monitoring/alerts/{id}/history`,
and `POST /monitoring/alerts/{id}/acknowledge`. Health becomes `UNKNOWN` when
observations are older than `ASSET_MONITOR_MAX_AGE_MINUTES` (default 15).
Airflow uses `ASSET_MONITOR_INTERVAL_MINUTES` (default 5),
`ASSET_MONITOR_PROGRESS_MINUTES` (default 45),
`ASSET_MONITOR_STALE_MINUTES` (default 15), and
`ASSET_MONITOR_REPLAY_ATTEMPTS` (default 3) and
`ASSET_MONITOR_OUTBOX_STALE_MINUTES` (default 15). Set these variables in the Compose
environment and recreate the corresponding container for changes to take effect.

This is not yet a complete monitoring solution. New outbox events record their
enqueue time; the age of older pending events remains explicitly unknown.
PostgreSQL connection failures are durably spooled on the Airflow data volume
and replayed into PostgreSQL when connectivity returns. A lost data volume
cannot preserve the spool. Reconciliation freshness uses the last successful
check rather than the immutable finding's creation time; existing findings with
no recorded check are treated as stale until checked. Per-asset reconciliation
and repair references and individual outbox event references are included.
Registry reconciliations now persist a separate last-successful-check pointer;
monitoring raises per-asset alerts with the reconciled run, finding details,
and check freshness. A stale or unavailable check keeps its alert active; only
a fresh reconciliation of that same run with no finding for the asset resolves
it. The aggregate scheduler warning counts fresh findings separately from
stale findings rather than presenting stale history as current failures.
Registry reconciliation is still initiated explicitly through the API; the
monitor does not independently rerun discovery or prove that unobserved
external data has not changed. Stage 14 is FULL against the agreed monitoring
criteria: authenticated reconciliation checks persist asset-specific evidence,
and the live monitoring DAG resolves only the freshly verified clear scope while
retaining findings-backed alerts. Those checks and alert histories also persist
across a PostgreSQL restart.
A failed collection fails the Airflow task rather than resolving alerts.
The SQLite/SequentialExecutor deployment and unauthenticated internal liveness
probe are intended only for the existing localhost development setup.
The paused `stage14_monitor_probe_*_20261126` DAGs are isolated verification
fixtures. Their source deliberately records an event without invoking the
activation callback, leaving a genuine missing-activation alert for review.

### Operator reviews (Stage 15 partial; ambiguous approval guard remains)

The authenticated governance API stores advisory reviews in PostgreSQL.
Approval does not execute a DAG or repair, and does not replace the separate
historical-disposition or repair authorization and validation endpoints.
Administrators can grant registry Operator membership to an existing active
Airflow user without granting Airflow user-list permissions:

```powershell
# Supply Airflow credentials privately rather than placing them in shell history.
curl.exe --user "$env:REGISTRY_API_USERNAME`:$env:REGISTRY_API_PASSWORD" `
  -X PUT http://localhost:8000/governance/operators/operator_name `
  -H "Content-Type: application/json" `
  -d '{\"enabled\":true,\"reason\":\"Assigned operational duties\"}'
curl.exe --user "$env:REGISTRY_API_USERNAME`:$env:REGISTRY_API_PASSWORD" `
  -X POST http://localhost:8000/governance/reviews `
  -H "Content-Type: application/json" `
  -d '{\"review_type\":\"ALERT\",\"source_id\":1,\"reason\":\"Investigate alert\"}'
```

`GET /governance/reviews` supports `asset_name`, `dag_id`, `severity`, and
`status` filters. Details and immutable audit entries are at
`GET /governance/reviews/{id}` and `/governance/reviews/{id}/history`.
Operators may assign themselves using `POST /governance/reviews/{id}/assign`
with `assigned_to` and `reason`; only Admins can assign another user or submit
`APPROVED`, `REJECTED`, or `RESOLVED` decisions to
`POST /governance/reviews/{id}/decisions` with a reason. Membership can be
revoked with the same PUT endpoint and `"enabled": false`. Authentication is
always checked with Airflow first. Revoke membership when a user is removed or
renamed; memberships use Airflow usernames and must not be inherited by a
different person if a username is reused.

Review source IDs are server-owned records: `ALERT` uses a monitoring alert ID;
`REPAIR_APPROVAL` a repair ID; `HISTORICAL_RUN` a historical disposition ID;
`AMBIGUOUS_ACTIVATION`, `DEPENDENCY_FAILURE`, and `RECONCILIATION` use a
scheduler finding ID; and `REGISTRATION_CONFLICT` uses a registry
reconciliation ID. Active monitoring alerts, actionable scheduler findings,
registry reconciliation conflicts, approved historical-run dispositions, and
authorized activation-repair requests create auditable review entries
automatically. Repeated sources are deduplicated. Review evidence is read from
the authoritative PostgreSQL source, locked during decisions where applicable,
and recorded with immutable history; scheduler findings must still be the
latest fresh finding to approve.

Approval remains disabled for historical-run, repair, registration-conflict,
dependency-failure, and alert reviews. Historical dispositions and repairs
must use their existing guarded workflows; registry conflicts and dependency
failures lack an independent approval-safe resolution check; monitoring alerts
are not independently re-probed for every source at decision time. These
protected review types can be investigated, assigned, rejected, or resolved,
but their reviews cannot authorize a repair, historical disposition, registry
change, or bypass a safety check. Ambiguous-activation and general
reconciliation reviews can currently be approved against the latest fresh
recorded finding; that approval is advisory and does not execute or repair
anything. However, the ambiguous-activation approval guard does not reject a
fresh finding that still contains ambiguous runs. Do not approve such a review
while the ambiguity remains unresolved.
Snapshots cannot atomically lock Airflow state across PostgreSQL, so separate
execution rechecks remain mandatory. Live role authorization, conflicting
concurrent decisions, alert and registry-conflict review creation, audit
persistence, and the complete regression suite have been verified. The
November 27, 2026 isolated live pass exercised automatic review creation for
historical runs, repairs, ambiguous activations, dependency failures, and
scheduler reconciliations, including authenticated role checks, assignments,
decision history, idempotency, stale-evidence rejection, and concurrent
decisions. A guarded repair completed through the existing API and scheduled
worker; a test-only future historical disposition was verified against a
later source run and then revoked. Nineteen review records and their histories
survived a PostgreSQL restart. Temporary test accounts and the temporary DAG
fixture were removed; test audit history and unresolved test findings were
preserved.

Stage 15 remains partial: no fresh ambiguous-activation review was approved,
because its source evidence remained ambiguous, and the current approval guard
does not fail closed for that case. A narrow guard and focused test, followed
by live retesting, are required before Stage 15 can be marked full. The
scheduled reconciliation worker completed the live requests; the separate
manual Airflow `tasks test` command could not run because its metadata cleanup
hit a missing `ab_user` table reference from `dag_run_note`.

The Airflow service requires the configured `basic_auth` API backend and is
available on `http://localhost:8085`. Compose runs the scheduler, webserver,
and triggerer through Airflow standalone and restarts the Airflow and API
containers automatically. This SQLite/SequentialExecutor setup is for local
development, not a production or multi-scheduler deployment.

Airflow's SQLite database and `airflow.cfg` are stored together in the
`airflow_metadata` Docker volume, separately from the existing PostgreSQL
registry volume. The configuration contains sensitive keys and must be
protected and backed up along with the database. Do not share the volume
between independently running Airflow instances. Preserve both volumes when
restarting or recreating containers; do not use `docker compose down -v`.

When migrating a pre-existing container whose database is outside this volume,
first make a consistent SQLite online backup and copy its `airflow.cfg` to
secure storage. Stop Airflow, take and check a final database copy (including
any SQLite journal or WAL files), and seed the new volume with the database
as `airflow.db` and its original configuration as `airflow.cfg`. Verify SQLite
integrity and the DAG-run counts before recreating Airflow. Keep the original
backup and configuration for rollback, and never initialize an empty database
over existing metadata. Backups and configuration can contain credentials and
other secrets: restrict access to them. On a fresh install, Airflow standalone
creates an admin account and may display its generated password in container
logs; restrict log access. Existing user accounts and passwords are not reset.

For local development, use a dedicated virtual environment with Airflow 2.7.2
and install the API dependencies with
`python -m pip install -r airflow/api-requirements.txt`. Set `PYTHONPATH` to
`airflow/dags` before starting `uvicorn asset_registry.api:app`. The pinned
Pydantic 1 and email-validator versions are compatible with Airflow's existing
Flask-AppBuilder dependency.

- **List all assets**: `GET /assets`
- **Register or update an asset (Admin)**: `POST /assets`
- **Asset details**: `GET /assets/{asset_name}`
- **Asset runtime history**: `GET /assets/{asset_name}/events`
- **Asset lineage**: `GET /assets/{asset_name}/lineage`
- **Asset versions**: `GET /assets/{asset_name}/versions`
- **Repair history and candidates**: `GET /repairs`

To run read-only integration tests against the live API and existing Iris
registry data:
Set `REGISTRY_API_USERNAME` and `REGISTRY_API_PASSWORD` privately in the
current process before running:
```powershell
$env:REGISTRY_API_URL="http://localhost:8000"
python -m unittest discover -s airflow/dags/asset_registry -p "test_api_integration.py"
```

### 7. Running Automated Tests
To run all tests (Stages 1–5):
```powershell
$env:AIRFLOW__CORE__DAGS_FOLDER="c:\dynamic-asset-governance\airflow\dags"; .\venv\Scripts\python -m unittest discover -s airflow/dags -p "test_*.py"
```

---

## STAGE 6 — DEPENDENCY & DATA LINEAGE TRACKING

### 1. Concepts
- **Dependency**: A relationship stating that one asset relies on another (e.g., `processed_customer_data.csv` depends on `customer_data.csv`).
- **Data Lineage**: The complete end-to-end map tracing where an asset originated, how it transformed through tasks, and what it feeds into downstream.
- **Upstream**: The parent/source assets that are required to produce a given target asset.
- **Downstream**: The child/target assets that rely on a given source asset.

### 2. Architecture & Database
We reuse the central PostgreSQL registry. Lineage relationships are stored in the `dependencies` table which maps `source_asset_id` to `target_asset_id`.

The system intelligently validates relationships (preventing dependencies on non-existent assets) and actively monitors for and prevents **circular dependencies** (where A depends on B, and B depends on A).

**Example Pipeline:**
```text
generate_data
      │
      ▼
customer_data.csv
      │
      ▼
process_data
      │
      ▼
processed_customer_data.csv
```

### 3. Running the Lineage CLI
The CLI provides powerful graph and recursive tracing features.

**View Full Graph:**
```powershell
python airflow/dags/lineage/lineage.py --graph
```

**View Upstream Lineage (What does this asset depend on?):**
```powershell
python airflow/dags/lineage/lineage.py --upstream processed_customer_data.csv
```

**View Downstream Lineage (What does this asset affect?):**
```powershell
python airflow/dags/lineage/lineage.py --downstream customer_data.csv
```

**View Full Asset Context (Tasks + Dependencies):**
```powershell
python airflow/dags/lineage/lineage.py --asset processed_customer_data.csv
```

### 4. FastAPI Service Endpoints
The existing API (`api.py`) now serves recursive lineage metadata:
- `GET /assets/{asset_name}/lineage`
- `GET /assets/{asset_name}/dependencies`

### 5. Future Integration Note: OpenLineage
Currently, the pipeline leverages the native PostgreSQL metadata layer for lightweight, customized dependency management (supporting future triggers). In later stages, **OpenLineage** may be integrated to broadcast events externally without replacing this core logic.

---

## STAGE 7 — DATASET-TRIGGERED SCHEDULING

### 1. Concepts
- **Dataset-Triggered Scheduling**: Moving beyond static time-based cron scheduling, pipelines can now react natively to the successful creation of data assets.
- **Trigger Events**: A historical record of exactly when and how a downstream pipeline was activated by an upstream asset, preventing duplicated or missed triggers.

### 2. Architecture & Flow
The custom Asset Registry serves as the source of truth for the triggering evaluation. By hooking into the runtime event logger, the platform immediately checks for downstream dependents.

**Trigger Execution Flow:**
```text
Upstream DAG
     ↓
Asset Produced
     ↓
Runtime Event
     ↓
Asset Registry
     ↓
Dependency Check
     ↓
Downstream DAG Trigger
     ↓
Airflow Scheduler
     ↓
Downstream DAG
```

### 3. Core Logic Rules
1. **Successful Trigger**: When a source event passes per-run validation, the registry commits a `REQUESTED` intent with a deterministic target run ID before calling Airflow. Confirmation changes the intent to `TRIGGERED`.
2. **Failure Prevention**: If an upstream task fails (logging a `FAILED` event), the downstream dependent is skipped, and a `NOT_TRIGGERED` event is securely logged.
3. **Duplicate Prevention and Recovery**: Callbacks for the same source DAG run and target DAG share an activation lock and deterministic target ID. Failed requests remain pending in the runtime outbox; replay confirms an existing matching Airflow run or retries creation. The replay DAG also recovers committed `REQUESTED` intents independently of the outbox. A conflicting run at that ID requires verification. Legacy failed trigger records are not automatically retried.
4. **Airflow State**: `trigger_status` describes creation, not completion. The replay DAG periodically records the observed Airflow state in `target_state` and the observation time in `state_checked_at`. A missing or unidentifiable run is reported as `not_found` or `verification_required`; inspect the replay task if the timestamp is stale.

Existing downstream runs with matching source-run metadata are checked before
creation. A matching or ambiguous unrecorded run blocks automatic activation
until an operator verifies it. A downstream run without source-run metadata
blocks automatic activations with `VERIFICATION_REQUIRED`. An administrator
can inspect an exact run and its decision history using
`GET /scheduling/historical-runs?target_dag_id=...&target_run_id=...&source_dag_id=...`.
After reviewing the evidence, an administrator can use
`POST /scheduling/historical-runs/dispositions` with `target_dag_id`,
`target_run_id`, `source_dag_id`, `decision` (`APPROVE_FUTURE` or `REVOKE`),
and a nonempty `evidence` explanation. Both endpoints require Airflow Admin
authorization. Decisions, the authenticated reviewer, the evidence and the
observed Airflow run are stored in append-only PostgreSQL history. Exact
retries are idempotent. Revocation is append-only and blocks later checks.
Only completed runs without source-run metadata can be approved. An approval
does not identify their source events and does not authorize repair.

An approval applies only to its exact, unchanged downstream run and source DAG.
The source DagRun must have a later Airflow database ID than the historical
run, and its queued, start and logical timestamps must all be later than the
approval. Missing or older timestamps, changed target evidence, and old
activations remain blocked. Consequently backfills and manually scheduled
logical dates in the past may require separate investigation. Existing
`VERIFICATION_REQUIRED` records are not automatically retried or rewritten.
Do not repair ambiguous cases.
For multi-asset activations, the periodic replay DAG links a deferred member
only after validating its source event, readiness, and the actual group
DagRun. Group members share the target run and observed state. The immutable
`trigger_group_links` table retains the previous member status and reason.

### 4. Running the Trigger CLI
Use an existing, recorded source run. The CLI uses the same validation,
idempotency, and recovery path as the runtime callback:
```powershell
docker compose exec airflow python /opt/airflow/dags/scheduling/dataset_trigger.py --asset iris.csv --run_id <source-run-id> --status produced
```

### 5. FastAPI Service Endpoints
Two new endpoints are available to analyze the schedule telemetry:
- `GET /assets/{asset_name}/triggers` — Retrieve history for a given dataset.
- `GET /triggers/{trigger_id}` — Inspect a specific trigger instance.

---

## STAGE 8 — REGISTRY SNAPSHOTS & VERSIONING

### 1. Concepts
- **Asset Versioning**: Each time an asset's metadata or status fundamentally changes, its version is incremented.
- **Snapshot**: A historical point-in-time record containing the exact state (status, metadata, and event details) of the asset when that version was created.

### 2. Why Historical Versions are Useful
Tracking historical versions allows the platform to answer "What happened to this asset over time?". Instead of just knowing an asset is currently `FAILED`, you can trace its path:
`Version 1 → REGISTERED`
`Version 2 → PRODUCED`
`Version 3 → UPDATED`
`Version 4 → FAILED`
This is critical for auditing, debugging pipeline regressions, and providing data consumers with confidence in data quality.

### 3. Architecture & Flow
- The `asset_versions` table stores immutable historical records.
- When an asset is registered or its state changes (via runtime events), the registry automatically increments the version and creates a snapshot, preserving previous versions.

### 4. FastAPI Service Endpoints
- `GET /assets/{asset_name}/versions` — Retrieve the full version history of an asset.
- `GET /assets/{asset_name}/versions/{version}` — Inspect a specific historical snapshot.

### 5. Running the Registry CLI for Versions
To view the version history of an asset:
```powershell
python airflow/dags/asset_registry/registry.py --asset customer_data.csv --versions
```
To view a specific snapshot:
```powershell
python airflow/dags/asset_registry/registry.py --asset customer_data.csv --version 2
```

---

## STAGE 9 — DEPENDENCY VALIDATION

### 1. Concepts
Stage 9 introduces rigorous validation to prevent data quality cascades. By thoroughly checking dependencies, the platform guarantees that downstream processing is only triggered when the environment is healthy.

### 2. Registration Validation
When registering dependencies, the system now guarantees correctness:
- **No Circular Dependencies**: Prevents cycles using BFS graph traversal.
- **No Duplicates**: Uses unique constraints to prevent redundant dependency records.

### 3. Activation Validation
Before a DAG is actually triggered by `dataset_trigger.py`, the system evaluates:
- **Upstream Exists**: The target source asset must be present in the registry.
- **Upstream Ready**: The target source asset must have a `PRODUCED` status.
- **Downstream Exists**: The target DAG must actively exist in the Airflow `DagBag`.

### 4. Dynamic Triggering
`dataset_trigger.py` no longer relies on hardcoded configuration. It actively queries the PostgreSQL `dependencies` table for downstream target assets, extracts their source DAGs, validates the activation, and successfully triggers them if valid.

---

## STAGE 16 — OPERATIONS DASHBOARD

The React/TypeScript dashboard is served from `http://localhost:3000` by the
Compose `dashboard` service. Run `docker compose up -d --build` after the
dashboard files are available. For frontend development, start Vite with
`npm ci` and `npm run dev` from `frontend`, then start the BFF in a second
PowerShell terminal:

```powershell
Set-Location frontend
$env:PORT = "4174"
$env:COOKIE_SECURE = "false"
$env:REGISTRY_API_URL = "http://localhost:8000"
npm run server
```

The Vite development server proxies `/bff` to that session service.

### Page-to-API integration matrix

| Dashboard page | Authenticated API evidence | Meaning / boundary |
| --- | --- | --- |
| Overview | `/assets`, `/airflow/dags`, `/monitoring/health`, `/monitoring/alerts`, `/governance/reviews`, `/repairs`, `/events` | Counts are computed from returned records; unavailable sources display as unavailable, not zero. |
| Asset registry | `/assets`, `/assets/{asset_name}/events`, `/assets/{asset_name}/versions` | Registered metadata and immutable version/event history. |
| Discovery | `/discovery/static`, `/assets`, `/events` | Static declarations come from the discovery snapshot; runtime activity comes from persisted PostgreSQL events. |
| Lineage | `/lineage` | Nodes and edges come from registered assets and dependency rows. |
| Executions | `/airflow/dags`, `/airflow/dags/{dag_id}/runs` | DAG and run state are fetched from the authenticated Airflow REST API; run configuration is omitted. |
| Reconciliation | `/registry/reconciliations/recent`, `/scheduler/reconciliation-findings/recent` | Persisted registry comparisons and scheduler findings, including their recorded results and timestamps. |
| Monitoring | `/monitoring/health`, `/monitoring/alerts`, `/monitoring/observations`, `/monitoring/alerts/{id}/history` | Alert acknowledgement is available only to effective Operators/Admins; acknowledging does not resolve an alert. |
| Repairs | `/repairs`, `/triggers` | Shows verified candidates, unverified candidates, activation records, and repair history. Repair execution is not exposed. |
| Governance reviews | `/governance/reviews`, `/governance/reviews/{id}`, `/governance/reviews/{id}/history` | Supports permitted self-assignment and Admin decisions; review approval does not execute or repair a DAG. |
| Access & audit | `/auth/session`, `/events`, `/monitoring/alerts`, `/governance/reviews`, `/governance/reviews/{id}/history` | Shows effective backend capabilities and recent persisted activity/audit evidence. |

The dashboard adds read-only FastAPI endpoints for effective identity
capabilities, authenticated Airflow DAG/run discovery, global asset events,
global lineage, the static discovery snapshot, recent trigger history, and
recent registry/scheduler reconciliation history. Existing protected API
routes remain the authority for role checks and decisions. The dashboard's
same-origin Node service keeps the Airflow Basic credential in an in-memory
server session, issues a short-lived `HttpOnly; SameSite=Strict` cookie, checks
the request origin on state-changing calls, and allowlists only the evidence
routes plus alert acknowledgement and review assignment/decision routes.
Sessions expire after 30 minutes idle or 8 hours absolute and are lost when the
service restarts. Local Compose disables the `Secure` cookie flag only because
the service is loopback-bound over HTTP; a deployment exposed through HTTPS
must set `COOKIE_SECURE=true`, configure `APP_ORIGIN` to the public HTTPS
origin, and use an appropriate shared session store before running multiple
dashboard instances.

Five diagrams are generated from live API records: static/runtime discovery
provenance, registry dependency lineage, DAG-to-run associations,
trigger/activation/repair evidence, and review-to-history audit timelines.
An empty or failed source is shown as empty or unavailable; the UI does not
substitute sample evidence or infer missing relationships.

The review page enables approval only for active `RECONCILIATION` reviews,
subject to the backend's latest-finding, freshness, and fingerprint checks.
`AMBIGUOUS_ACTIVATION` approval remains visibly disabled; no frontend control
can bypass backend safety checks. Stage 15 remains **PARTIAL** until its
documented backend ambiguous-approval guard is corrected and live-verified.

Run dashboard checks from `frontend` with `npm test` and `npm run build`.
FastAPI dashboard endpoint tests are in
`airflow/dags/asset_registry/test_api.py`. Authenticated live data requires a
valid Airflow account at sign-in; the dashboard never embeds credentials or
fixture records in its source.
