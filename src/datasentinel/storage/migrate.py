"""
DataSentinel database migration script.

Creates all required tables in PostgreSQL / TimescaleDB and attempts to
convert time-series tables to hypertables when TimescaleDB is installed.

Usage:
    python -m datasentinel.storage.migrate
    datasentinel migrate           (via CLI)
"""

from __future__ import annotations

import asyncio
import sys

import asyncpg
import structlog

from datasentinel.config import settings

logger = structlog.get_logger(__name__)

# ── DDL ────────────────────────────────────────────────────────────────

_SCHEMA_SQL = """
-- ── Scan reports ────────────────────────────────────────────────────
-- One row per scan cycle; raw_report stores the full JSON for replay.
CREATE TABLE IF NOT EXISTS scan_reports (
    id              BIGSERIAL       PRIMARY KEY,
    sandbox         TEXT            NOT NULL,
    scan_id         TEXT            NOT NULL,
    scanned_at      TIMESTAMPTZ     NOT NULL,
    schemas_scanned INT             NOT NULL DEFAULT 0,
    critical_count  INT             NOT NULL DEFAULT 0,
    warning_count   INT             NOT NULL DEFAULT 0,
    info_count      INT             NOT NULL DEFAULT 0,
    raw_report      JSONB           NOT NULL,
    created_at      TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    CONSTRAINT scan_reports_scan_id_key UNIQUE (scan_id)
);

CREATE INDEX IF NOT EXISTS idx_scan_reports_sandbox
    ON scan_reports (sandbox, scanned_at DESC);

-- ── Governance issues ────────────────────────────────────────────────
-- One row per detected schema change; resolved_at is set when fixed.
CREATE TABLE IF NOT EXISTS governance_issues (
    id           BIGSERIAL   PRIMARY KEY,
    scan_id      TEXT        NOT NULL,
    sandbox      TEXT        NOT NULL,
    schema_id    TEXT        NOT NULL,
    schema_title TEXT        NOT NULL,
    change_type  TEXT        NOT NULL,
    severity     TEXT        NOT NULL,
    field_path   TEXT        NOT NULL,
    description  TEXT        NOT NULL,
    old_value    TEXT,
    new_value    TEXT,
    detected_at  TIMESTAMPTZ NOT NULL,
    resolved_at  TIMESTAMPTZ,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_governance_issues_sandbox_severity
    ON governance_issues (sandbox, severity, resolved_at);

CREATE INDEX IF NOT EXISTS idx_governance_issues_scan_id
    ON governance_issues (scan_id);

-- ── Health scores ────────────────────────────────────────────────────
-- One row per health score computation; ideal TimescaleDB hypertable.
CREATE TABLE IF NOT EXISTS health_scores (
    id               BIGSERIAL        PRIMARY KEY,
    sandbox          TEXT             NOT NULL,
    overall_score    DOUBLE PRECISION NOT NULL,
    schema_score     DOUBLE PRECISION NOT NULL,
    identity_score   DOUBLE PRECISION NOT NULL,
    ingestion_score  DOUBLE PRECISION NOT NULL,
    grade            TEXT             NOT NULL,
    components       JSONB            NOT NULL,
    computed_at      TIMESTAMPTZ      NOT NULL,
    created_at       TIMESTAMPTZ      NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_health_scores_sandbox_computed_at
    ON health_scores (sandbox, computed_at DESC);
"""

# TimescaleDB hypertables — attempted but not required
_HYPERTABLE_SQL = [
    "SELECT create_hypertable('scan_reports', 'scanned_at', if_not_exists => TRUE, migrate_data => TRUE);",
    "SELECT create_hypertable('health_scores', 'computed_at', if_not_exists => TRUE, migrate_data => TRUE);",
]


# ── Migration runner ───────────────────────────────────────────────────

async def run_migrations() -> None:
    """Create tables and (if available) TimescaleDB hypertables."""
    # asyncpg expects a plain postgres:// DSN
    dsn = settings.database.dsn.replace("postgresql+asyncpg://", "postgresql://")

    logger.info(
        "migrate.connecting",
        host=settings.database.host,
        port=settings.database.port,
        database=settings.database.database,
    )

    try:
        conn = await asyncpg.connect(dsn)
    except Exception as e:
        logger.error("migrate.connection_failed", error=str(e))
        sys.exit(1)

    try:
        await conn.execute(_SCHEMA_SQL)
        logger.info("migrate.tables_created_ok")

        for sql in _HYPERTABLE_SQL:
            try:
                await conn.execute(sql)
                table = sql.split("'")[1]
                logger.info("migrate.hypertable_created", table=table)
            except Exception as e:
                logger.warning(
                    "migrate.hypertable_skipped",
                    hint="TimescaleDB extension not installed — plain table used",
                    error=str(e),
                )

        logger.info("migrate.complete")
    finally:
        await conn.close()


def main() -> None:
    structlog.configure(
        processors=[
            structlog.processors.add_log_level,
            structlog.dev.ConsoleRenderer(),
        ],
    )
    asyncio.run(run_migrations())


if __name__ == "__main__":
    main()
