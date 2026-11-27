from contextlib import contextmanager

from asset_registry.database import get_db_connection
from asset_registry.registry import _lock_asset_name


@contextmanager
def _connection():
    conn = get_db_connection()
    try:
        with conn:
            yield conn
    finally:
        conn.close()


def get_version_integrity(asset_name):
    with _connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT a.asset_name, a.version AS current_version,
                    COALESCE((
                        SELECT jsonb_agg(jsonb_build_object(
                            'version', missing.version,
                            'assessment', COALESCE(assessment.assessment, 'REVIEW_REQUIRED'),
                            'assessment_id', assessment.assessment_id,
                            'evidence', assessment.evidence,
                            'assessed_by', assessment.assessed_by,
                            'assessed_at', assessment.assessed_at
                        ) ORDER BY missing.version)
                        FROM generate_series(1, a.version) AS missing(version)
                        LEFT JOIN asset_versions v
                            ON v.asset_id = a.asset_id AND v.version = missing.version
                        LEFT JOIN LATERAL (
                            SELECT assessment_id, assessment, evidence, assessed_by, assessed_at
                            FROM asset_version_gap_assessments
                            WHERE asset_id = a.asset_id AND version = missing.version
                            ORDER BY assessment_id DESC LIMIT 1
                        ) assessment ON TRUE
                        WHERE v.id IS NULL
                    ), '[]'::jsonb) AS gaps,
                    COALESCE((
                        SELECT jsonb_agg(v.version ORDER BY v.version)
                        FROM asset_versions v
                        WHERE v.asset_id = a.asset_id AND (v.version < 1 OR v.version > a.version)
                    ), '[]'::jsonb) AS extra_versions
                FROM assets a WHERE a.asset_name = %s
            """, (asset_name,))
            row = cur.fetchone()
            return dict(row) if row else None


def get_gap_assessments(asset_name, version):
    with _connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT h.assessment_id, h.version, h.assessment, h.evidence,
                       h.assessed_by, h.assessed_at
                FROM asset_version_gap_assessments h
                JOIN assets a ON a.asset_id = h.asset_id
                WHERE a.asset_name = %s AND h.version = %s
                ORDER BY h.assessment_id
            """, (asset_name, version))
            return [dict(row) for row in cur.fetchall()]


def assess_version_gap(asset_name, version, assessment, evidence, assessed_by):
    if assessment not in {"REVIEW_REQUIRED", "RECOVERABLE", "PERMANENTLY_UNAVAILABLE"}:
        raise ValueError("Invalid gap assessment")
    if version < 1 or not evidence.strip() or not assessed_by.strip():
        raise ValueError("Version, evidence and assessor are required")
    with _connection() as conn:
        with conn.cursor() as cur:
            _lock_asset_name(cur, asset_name)
            cur.execute("SELECT asset_id, version FROM assets WHERE asset_name = %s FOR UPDATE",
                        (asset_name,))
            asset = cur.fetchone()
            if not asset:
                raise LookupError("Asset not found")
            if version > asset["version"]:
                raise ValueError("Version exceeds the current asset version")
            cur.execute("SELECT 1 FROM asset_versions WHERE asset_id = %s AND version = %s",
                        (asset["asset_id"], version))
            if cur.fetchone():
                raise ValueError("Version snapshot already exists")
            cur.execute("""
                INSERT INTO asset_version_gap_assessments
                    (asset_id, version, assessment, evidence, assessed_by)
                VALUES (%s, %s, %s, %s, %s)
                RETURNING assessment_id, version, assessment, evidence, assessed_by, assessed_at
            """, (asset["asset_id"], version, assessment, evidence, assessed_by))
            return dict(cur.fetchone())
