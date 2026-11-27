import os
import logging
import psycopg2
from psycopg2.extras import RealDictCursor

def get_db_connection():
    host = os.environ.get('ASSET_REGISTRY_DB_HOST', 'localhost')
    port = os.environ.get('ASSET_REGISTRY_DB_PORT', '5432')
    database = os.environ.get('ASSET_REGISTRY_DB_NAME', 'asset_registry')
    user = os.environ.get('ASSET_REGISTRY_DB_USER', 'asset_admin')
    password = os.environ.get('ASSET_REGISTRY_DB_PASSWORD')
    if not password:
        raise RuntimeError("ASSET_REGISTRY_DB_PASSWORD is required")

    try:
        conn = psycopg2.connect(
            host=host,
            port=port,
            database=database,
            user=user,
            password=password,
            cursor_factory=RealDictCursor
        )
        return conn
    except Exception as e:
        logging.error(f"Failed to connect to the PostgreSQL database at {host}:{port}/{database}. Error: {e}")
        raise

def init_db():
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            # Create assets table
            cur.execute("""
                CREATE TABLE IF NOT EXISTS assets (
                    asset_id SERIAL PRIMARY KEY,
                    asset_name VARCHAR(255) UNIQUE NOT NULL,
                    asset_path VARCHAR(512),
                    asset_type VARCHAR(50),
                    source_dag VARCHAR(255),
                    source_task VARCHAR(255),
                    discovery_type VARCHAR(50),
                    status VARCHAR(50) DEFAULT 'REGISTERED',
                    version INTEGER DEFAULT 1,
                    created_at TIMESTAMP DEFAULT NOW(),
                    updated_at TIMESTAMP DEFAULT NOW()
                );
            """)

            # Create asset_versions table for Stage 8
            cur.execute("""
                CREATE TABLE IF NOT EXISTS asset_versions (
                    id SERIAL PRIMARY KEY,
                    asset_id INTEGER REFERENCES assets(asset_id) ON DELETE CASCADE,
                    version INTEGER NOT NULL,
                    status VARCHAR(50),
                    event_type VARCHAR(50),
                    metadata JSONB,
                    created_at TIMESTAMP DEFAULT NOW(),
                    UNIQUE(asset_id, version)
                );
            """)
            cur.execute("""
                CREATE OR REPLACE FUNCTION prevent_asset_version_mutation()
                RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    RAISE EXCEPTION 'asset version history is immutable';
                END;
                $$
            """)
            cur.execute("""
                DO $$
                BEGIN
                    IF NOT EXISTS (
                        SELECT 1 FROM pg_trigger
                        WHERE tgrelid = 'asset_versions'::regclass
                          AND tgname = 'asset_versions_immutable' AND NOT tgisinternal
                    ) THEN
                        CREATE TRIGGER asset_versions_immutable
                        BEFORE UPDATE OR DELETE ON asset_versions
                        FOR EACH ROW EXECUTE FUNCTION prevent_asset_version_mutation();
                    END IF;
                END;
                $$
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS asset_version_gap_assessments (
                    assessment_id BIGSERIAL PRIMARY KEY,
                    asset_id INTEGER NOT NULL REFERENCES assets(asset_id),
                    version INTEGER NOT NULL CHECK (version > 0),
                    assessment VARCHAR(32) NOT NULL CHECK
                        (assessment IN ('REVIEW_REQUIRED', 'RECOVERABLE', 'PERMANENTLY_UNAVAILABLE')),
                    evidence TEXT NOT NULL CHECK (length(trim(evidence)) > 0),
                    assessed_by VARCHAR(255) NOT NULL,
                    assessed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)
            cur.execute("""
                CREATE INDEX IF NOT EXISTS asset_version_gap_assessments_lookup
                ON asset_version_gap_assessments (asset_id, version, assessment_id DESC)
            """)
            cur.execute("""
                DO $$
                BEGIN
                    IF NOT EXISTS (
                        SELECT 1 FROM pg_trigger
                        WHERE tgrelid = 'asset_version_gap_assessments'::regclass
                          AND tgname = 'asset_version_gap_assessments_immutable' AND NOT tgisinternal
                    ) THEN
                        CREATE TRIGGER asset_version_gap_assessments_immutable
                        BEFORE UPDATE OR DELETE ON asset_version_gap_assessments
                        FOR EACH ROW EXECUTE FUNCTION prevent_asset_version_mutation();
                    END IF;
                END;
                $$
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS historical_run_dispositions (
                    disposition_id BIGSERIAL PRIMARY KEY,
                    target_dag_id VARCHAR(255) NOT NULL,
                    target_run_id VARCHAR(255) NOT NULL,
                    source_dag_id VARCHAR(255) NOT NULL,
                    decision VARCHAR(32) NOT NULL CHECK (decision IN ('APPROVE_FUTURE', 'REVOKE')),
                    evidence TEXT NOT NULL CHECK (length(trim(evidence)) > 0),
                    reviewed_by VARCHAR(255) NOT NULL,
                    reviewed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
                    run_snapshot JSONB NOT NULL
                )
            """)
            cur.execute("""
                CREATE INDEX IF NOT EXISTS historical_run_dispositions_lookup
                ON historical_run_dispositions (target_dag_id, target_run_id, source_dag_id, disposition_id DESC)
            """)
            cur.execute("""
                DO $$
                BEGIN
                    IF NOT EXISTS (
                        SELECT 1 FROM pg_trigger WHERE tgrelid = 'historical_run_dispositions'::regclass
                          AND tgname = 'historical_run_dispositions_immutable' AND NOT tgisinternal
                    ) THEN
                        CREATE TRIGGER historical_run_dispositions_immutable
                        BEFORE UPDATE OR DELETE ON historical_run_dispositions
                        FOR EACH ROW EXECUTE FUNCTION prevent_asset_version_mutation();
                    END IF;
                END;
                $$
            """)

            # Create asset_events table
            cur.execute("""
                CREATE TABLE IF NOT EXISTS asset_events (
                    event_id SERIAL PRIMARY KEY,
                    asset_id INTEGER REFERENCES assets(asset_id) ON DELETE CASCADE,
                    dag_run_id VARCHAR(255),
                    task_id VARCHAR(255),
                    event_type VARCHAR(50),
                    runtime_status VARCHAR(50),
                    event_time TIMESTAMP DEFAULT NOW()
                );
            """)
            cur.execute("ALTER TABLE asset_events ADD COLUMN IF NOT EXISTS event_key VARCHAR(64)")
            cur.execute("ALTER TABLE asset_events ADD COLUMN IF NOT EXISTS source_dag VARCHAR(255)")
            cur.execute("""
                CREATE UNIQUE INDEX IF NOT EXISTS asset_events_event_key_unique
                ON asset_events (event_key) WHERE event_key IS NOT NULL
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS registry_reconciliations (
                    reconciliation_id BIGSERIAL PRIMARY KEY,
                    dag_id VARCHAR(255) NOT NULL,
                    dag_run_id VARCHAR(255) NOT NULL,
                    fingerprint CHAR(64) NOT NULL,
                    result JSONB NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)
            cur.execute("""
                CREATE INDEX IF NOT EXISTS registry_reconciliations_scope_idx
                ON registry_reconciliations (dag_id, dag_run_id, reconciliation_id DESC)
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS registry_reconciliation_checks (
                    dag_id VARCHAR(255) NOT NULL,
                    dag_run_id VARCHAR(255) NOT NULL,
                    reconciliation_id BIGINT NOT NULL
                        REFERENCES registry_reconciliations(reconciliation_id),
                    checked_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
                    PRIMARY KEY (dag_id, dag_run_id)
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS scheduler_reconciliation_findings (
                    finding_id BIGSERIAL PRIMARY KEY,
                    asset_name VARCHAR(255) NOT NULL,
                    target_dag_id VARCHAR(255) NOT NULL,
                    source_run_id VARCHAR(255) NOT NULL,
                    fingerprint CHAR(64) NOT NULL,
                    result JSONB NOT NULL,
                    observed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
                )
            """)
            cur.execute("""
                CREATE INDEX IF NOT EXISTS scheduler_reconciliation_findings_scope_idx
                ON scheduler_reconciliation_findings
                    (asset_name, target_dag_id, source_run_id, finding_id DESC)
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS scheduler_reconciliation_checks (
                    asset_name VARCHAR(255) NOT NULL,
                    target_dag_id VARCHAR(255) NOT NULL,
                    source_run_id VARCHAR(255) NOT NULL,
                    finding_id BIGINT NOT NULL REFERENCES scheduler_reconciliation_findings(finding_id),
                    checked_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
                    PRIMARY KEY (asset_name, target_dag_id, source_run_id)
                )
            """)
            cur.execute("""
                DO $$
                BEGIN
                    IF NOT EXISTS (
                        SELECT 1 FROM pg_trigger WHERE tgrelid = 'scheduler_reconciliation_findings'::regclass
                          AND tgname = 'scheduler_reconciliation_findings_immutable' AND NOT tgisinternal
                    ) THEN
                        CREATE TRIGGER scheduler_reconciliation_findings_immutable
                        BEFORE UPDATE OR DELETE ON scheduler_reconciliation_findings
                        FOR EACH ROW EXECUTE FUNCTION prevent_asset_version_mutation();
                    END IF;
                END;
                $$
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS scheduler_reconciliation_requests (
                    request_id BIGSERIAL PRIMARY KEY,
                    asset_name VARCHAR(255) NOT NULL,
                    target_dag_id VARCHAR(255) NOT NULL,
                    source_run_id VARCHAR(255) NOT NULL,
                    requested_by VARCHAR(255) NOT NULL,
                    requested_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
                    status VARCHAR(16) NOT NULL DEFAULT 'PENDING'
                        CHECK (status IN ('PENDING', 'COMPLETED', 'FAILED')),
                    finding_id BIGINT REFERENCES scheduler_reconciliation_findings(finding_id),
                    error_message TEXT,
                    completed_at TIMESTAMPTZ
                )
            """)
            cur.execute("""
                CREATE INDEX IF NOT EXISTS scheduler_reconciliation_requests_pending_idx
                ON scheduler_reconciliation_requests (request_id) WHERE status = 'PENDING'
            """)

            # Create dependencies table
            cur.execute("""
                CREATE TABLE IF NOT EXISTS dependencies (
                    dependency_id SERIAL PRIMARY KEY,
                    source_asset_id INTEGER REFERENCES assets(asset_id) ON DELETE CASCADE,
                    target_asset_id INTEGER REFERENCES assets(asset_id) ON DELETE CASCADE,
                    dependency_type VARCHAR(50),
                    created_at TIMESTAMP DEFAULT NOW(),
                    UNIQUE(source_asset_id, target_asset_id)
                );
            """)

            # Create trigger_events table for Stage 7
            cur.execute("""
                CREATE TABLE IF NOT EXISTS trigger_events (
                    trigger_id SERIAL PRIMARY KEY,
                    source_asset_id INTEGER REFERENCES assets(asset_id) ON DELETE CASCADE,
                    target_dag_id VARCHAR(255),
                    source_run_id VARCHAR(255),
                    trigger_status VARCHAR(50),
                    target_run_id VARCHAR(255),
                    error_message TEXT,
                    triggered_at TIMESTAMP DEFAULT NOW(),
                    UNIQUE(source_asset_id, target_dag_id, source_run_id)
                );
            """)
            cur.execute("ALTER TABLE trigger_events ADD COLUMN IF NOT EXISTS source_dag VARCHAR(255)")
            cur.execute("ALTER TABLE trigger_events ADD COLUMN IF NOT EXISTS asset_metadata JSONB")
            cur.execute("ALTER TABLE trigger_events ADD COLUMN IF NOT EXISTS target_state VARCHAR(50)")
            cur.execute("ALTER TABLE trigger_events ADD COLUMN IF NOT EXISTS state_checked_at TIMESTAMPTZ")
            cur.execute("ALTER TABLE trigger_events ADD COLUMN IF NOT EXISTS group_trigger_id INTEGER REFERENCES trigger_events(trigger_id)")
            cur.execute("""
                CREATE TABLE IF NOT EXISTS trigger_group_links (
                    link_id BIGSERIAL PRIMARY KEY,
                    member_trigger_id INTEGER NOT NULL UNIQUE REFERENCES trigger_events(trigger_id),
                    owner_trigger_id INTEGER NOT NULL REFERENCES trigger_events(trigger_id),
                    previous_status VARCHAR(50),
                    previous_error TEXT,
                    linked_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)
            cur.execute("""
                DO $$
                BEGIN
                    IF NOT EXISTS (
                        SELECT 1 FROM pg_trigger WHERE tgrelid = 'trigger_group_links'::regclass
                          AND tgname = 'trigger_group_links_immutable' AND NOT tgisinternal
                    ) THEN
                        CREATE TRIGGER trigger_group_links_immutable
                        BEFORE UPDATE OR DELETE ON trigger_group_links
                        FOR EACH ROW EXECUTE FUNCTION prevent_asset_version_mutation();
                    END IF;
                END;
                $$
            """)

            # Create repair_events table for Stage 8
            cur.execute("""
                CREATE TABLE IF NOT EXISTS repair_events (
                    repair_id SERIAL PRIMARY KEY,
                    trigger_id INTEGER REFERENCES trigger_events(trigger_id) ON DELETE SET NULL,
                    source_asset_id INTEGER REFERENCES assets(asset_id) ON DELETE CASCADE,
                    target_dag_id VARCHAR(255),
                    source_run_id VARCHAR(255),
                    repair_status VARCHAR(50),
                    original_trigger_status VARCHAR(50),
                    repair_attempt INTEGER DEFAULT 1,
                    target_run_id VARCHAR(255),
                    error_message TEXT,
                    repaired_at TIMESTAMP DEFAULT NOW(),
                    UNIQUE(source_asset_id, target_dag_id, source_run_id)
                );
            """)
            cur.execute("ALTER TABLE repair_events ADD COLUMN IF NOT EXISTS source_dag VARCHAR(255)")
            cur.execute("ALTER TABLE repair_events ADD COLUMN IF NOT EXISTS requested_by VARCHAR(255)")
            cur.execute("ALTER TABLE repair_events ADD COLUMN IF NOT EXISTS asset_metadata JSONB")
            cur.execute("ALTER TABLE repair_events ADD COLUMN IF NOT EXISTS target_state VARCHAR(50)")
            cur.execute("ALTER TABLE repair_events ADD COLUMN IF NOT EXISTS state_checked_at TIMESTAMPTZ")
            cur.execute("""
                CREATE TABLE IF NOT EXISTS repair_event_history (
                    history_id BIGSERIAL PRIMARY KEY,
                    repair_id INTEGER NOT NULL REFERENCES repair_events(repair_id),
                    repair_status VARCHAR(50) NOT NULL,
                    target_state VARCHAR(50),
                    detail TEXT,
                    recorded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS monitoring_observations (
                    observation_id BIGSERIAL PRIMARY KEY,
                    cycle_id UUID NOT NULL,
                    component VARCHAR(100) NOT NULL,
                    condition_key VARCHAR(255) NOT NULL,
                    severity VARCHAR(16) NOT NULL CHECK (severity IN ('INFO', 'WARNING', 'CRITICAL')),
                    is_active BOOLEAN NOT NULL,
                    details JSONB NOT NULL,
                    observed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS monitoring_alerts (
                    alert_id BIGSERIAL PRIMARY KEY,
                    condition_key VARCHAR(255) NOT NULL,
                    component VARCHAR(100) NOT NULL,
                    severity VARCHAR(16) NOT NULL CHECK (severity IN ('WARNING', 'CRITICAL')),
                    status VARCHAR(16) NOT NULL CHECK (status IN ('OPEN', 'ACKNOWLEDGED', 'RESOLVED')),
                    details JSONB NOT NULL,
                    opened_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
                    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
                    resolved_at TIMESTAMPTZ,
                    acknowledged_by VARCHAR(255),
                    acknowledged_at TIMESTAMPTZ
                )
            """)
            cur.execute("""
                CREATE UNIQUE INDEX IF NOT EXISTS monitoring_alerts_active_key_idx
                ON monitoring_alerts (condition_key) WHERE status IN ('OPEN', 'ACKNOWLEDGED')
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS monitoring_alert_history (
                    history_id BIGSERIAL PRIMARY KEY,
                    alert_id BIGINT NOT NULL REFERENCES monitoring_alerts(alert_id),
                    status VARCHAR(16) NOT NULL,
                    actor VARCHAR(255) NOT NULL,
                    recorded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS monitoring_outage_receipts (
                    incident_id UUID PRIMARY KEY,
                    detected_at TIMESTAMPTZ NOT NULL,
                    recorded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS registry_operator_memberships (
                    username VARCHAR(255) PRIMARY KEY,
                    enabled BOOLEAN NOT NULL,
                    updated_by VARCHAR(255) NOT NULL,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS registry_operator_membership_history (
                    history_id BIGSERIAL PRIMARY KEY,
                    username VARCHAR(255) NOT NULL,
                    enabled BOOLEAN NOT NULL,
                    actor VARCHAR(255) NOT NULL,
                    reason TEXT NOT NULL CHECK (length(trim(reason)) > 0),
                    recorded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS operator_reviews (
                    review_id BIGSERIAL PRIMARY KEY,
                    review_type VARCHAR(32) NOT NULL CHECK (review_type IN
                        ('HISTORICAL_RUN', 'REGISTRATION_CONFLICT', 'DEPENDENCY_FAILURE',
                         'AMBIGUOUS_ACTIVATION', 'REPAIR_APPROVAL', 'RECONCILIATION', 'ALERT')),
                    source_id BIGINT NOT NULL CHECK (source_id > 0),
                    status VARCHAR(16) NOT NULL CHECK (status IN
                        ('OPEN', 'IN_REVIEW', 'APPROVED', 'REJECTED', 'RESOLVED')),
                    severity VARCHAR(16) NOT NULL CHECK (severity IN ('INFO', 'WARNING', 'CRITICAL')),
                    asset_name VARCHAR(255),
                    dag_id VARCHAR(255),
                    evidence JSONB NOT NULL,
                    evidence_fingerprint CHAR(64) NOT NULL,
                    created_by VARCHAR(255) NOT NULL,
                    assigned_to VARCHAR(255),
                    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
                )
            """)
            cur.execute("""
                CREATE UNIQUE INDEX IF NOT EXISTS operator_reviews_active_source_idx
                ON operator_reviews (review_type, source_id) WHERE status IN ('OPEN', 'IN_REVIEW')
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS operator_review_history (
                    history_id BIGSERIAL PRIMARY KEY,
                    review_id BIGINT NOT NULL REFERENCES operator_reviews(review_id),
                    action VARCHAR(16) NOT NULL,
                    actor VARCHAR(255) NOT NULL,
                    reason TEXT NOT NULL CHECK (length(trim(reason)) > 0),
                    assigned_to VARCHAR(255),
                    evidence_fingerprint CHAR(64) NOT NULL,
                    recorded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
                )
            """)
            for table in ("monitoring_observations", "monitoring_alert_history",
                          "registry_operator_membership_history", "operator_review_history"):
                cur.execute(f"""
                    DO $$
                    BEGIN
                        IF NOT EXISTS (
                            SELECT 1 FROM pg_trigger WHERE tgrelid = '{table}'::regclass
                              AND tgname = '{table}_immutable' AND NOT tgisinternal
                        ) THEN
                            CREATE TRIGGER {table}_immutable BEFORE UPDATE OR DELETE ON {table}
                            FOR EACH ROW EXECUTE FUNCTION prevent_asset_version_mutation();
                        END IF;
                    END;
                    $$
                """)
            cur.execute("""
                DO $$
                BEGIN
                    IF NOT EXISTS (
                        SELECT 1 FROM pg_trigger WHERE tgrelid = 'repair_event_history'::regclass
                          AND tgname = 'repair_event_history_immutable' AND NOT tgisinternal
                    ) THEN
                        CREATE TRIGGER repair_event_history_immutable
                        BEFORE UPDATE OR DELETE ON repair_event_history
                        FOR EACH ROW EXECUTE FUNCTION prevent_asset_version_mutation();
                    END IF;
                END;
                $$
            """)
            conn.commit()
            logging.info("Database schemas initialized successfully.")
    except Exception as e:
        conn.rollback()
        logging.error(f"Error initializing database tables: {e}")
        raise
    finally:
        conn.close()
