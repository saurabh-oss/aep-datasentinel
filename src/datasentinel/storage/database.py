"""
DataSentinel database layer — async PostgreSQL / TimescaleDB.

Persists scan reports, governance issues, and health scores.
Degrades gracefully when the database is not reachable (returns None / empty lists).
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any

import structlog
from sqlalchemy import (
    BigInteger,
    Column,
    Double,
    Index,
    Integer,
    JSON,
    Text,
    TIMESTAMP,
    func,
    select,
    text,
)
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine
from sqlalchemy.orm import DeclarativeBase

from datasentinel.config import settings

if TYPE_CHECKING:
    from datasentinel.core.schema_drift import DriftReport
    from datasentinel.core.health_scorer import HealthScore

logger = structlog.get_logger(__name__)


# ── ORM Models ─────────────────────────────────────────────────────────

class Base(DeclarativeBase):
    pass


class ScanReportRow(Base):
    __tablename__ = "scan_reports"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    sandbox = Column(Text, nullable=False)
    scan_id = Column(Text, nullable=False, unique=True)
    scanned_at = Column(TIMESTAMP(timezone=True), nullable=False)
    schemas_scanned = Column(Integer, nullable=False, default=0)
    critical_count = Column(Integer, nullable=False, default=0)
    warning_count = Column(Integer, nullable=False, default=0)
    info_count = Column(Integer, nullable=False, default=0)
    raw_report = Column(JSON, nullable=False)
    created_at = Column(TIMESTAMP(timezone=True), server_default=func.now())

    __table_args__ = (
        Index("idx_scan_reports_sandbox_scanned_at", "sandbox", "scanned_at"),
    )


class GovernanceIssueRow(Base):
    __tablename__ = "governance_issues"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    scan_id = Column(Text, nullable=False)
    sandbox = Column(Text, nullable=False)
    schema_id = Column(Text, nullable=False)
    schema_title = Column(Text, nullable=False)
    change_type = Column(Text, nullable=False)
    severity = Column(Text, nullable=False)
    field_path = Column(Text, nullable=False)
    description = Column(Text, nullable=False)
    old_value = Column(Text)
    new_value = Column(Text)
    detected_at = Column(TIMESTAMP(timezone=True), nullable=False)
    resolved_at = Column(TIMESTAMP(timezone=True))
    created_at = Column(TIMESTAMP(timezone=True), server_default=func.now())

    __table_args__ = (
        Index("idx_governance_issues_sandbox_severity", "sandbox", "severity"),
        Index("idx_governance_issues_scan_id", "scan_id"),
    )


class HealthScoreRow(Base):
    __tablename__ = "health_scores"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    sandbox = Column(Text, nullable=False)
    overall_score = Column(Double, nullable=False)
    schema_score = Column(Double, nullable=False)
    identity_score = Column(Double, nullable=False)
    ingestion_score = Column(Double, nullable=False)
    grade = Column(Text, nullable=False)
    components = Column(JSON, nullable=False)
    computed_at = Column(TIMESTAMP(timezone=True), nullable=False)
    created_at = Column(TIMESTAMP(timezone=True), server_default=func.now())

    __table_args__ = (
        Index("idx_health_scores_sandbox_computed_at", "sandbox", "computed_at"),
    )


# ── Repository ─────────────────────────────────────────────────────────

class DatabaseRepository:
    """
    Async repository for persisting DataSentinel governance data.

    All methods catch exceptions and log warnings rather than raising —
    the application continues running even when the DB is unavailable.
    """

    _engine: AsyncEngine | None = None
    _available: bool = False

    async def _get_engine(self) -> AsyncEngine:
        if self._engine is None:
            self._engine = create_async_engine(
                settings.database.dsn,
                pool_size=5,
                max_overflow=10,
                pool_pre_ping=True,
                echo=settings.debug,
            )
        return self._engine

    async def check_connection(self) -> bool:
        """Test database connectivity and set the availability flag."""
        try:
            engine = await self._get_engine()
            async with engine.connect() as conn:
                await conn.execute(text("SELECT 1"))
            self._available = True
            logger.info("database.connection_ok")
            return True
        except Exception as e:
            self._available = False
            logger.warning("database.unavailable", error=str(e))
            return False

    # ── Write operations ───────────────────────────────────────────────

    async def save_scan_report(self, report: "DriftReport") -> None:
        """Persist a completed drift scan report and its individual issues."""
        if not self._available:
            return
        try:
            engine = await self._get_engine()
            async with AsyncSession(engine) as session:
                row = ScanReportRow(
                    sandbox=report.sandbox,
                    scan_id=report.scan_id,
                    scanned_at=report.scanned_at,
                    schemas_scanned=report.schemas_scanned,
                    critical_count=report.critical_count,
                    warning_count=report.warning_count,
                    info_count=report.info_count,
                    raw_report=report.to_dict(),
                )
                session.add(row)

                for change in report.changes:
                    issue = GovernanceIssueRow(
                        scan_id=report.scan_id,
                        sandbox=report.sandbox,
                        schema_id=change.schema_id,
                        schema_title=change.schema_title,
                        change_type=change.change_type.value,
                        severity=change.severity.value,
                        field_path=change.field_path,
                        description=change.description,
                        old_value=str(change.old_value) if change.old_value is not None else None,
                        new_value=str(change.new_value) if change.new_value is not None else None,
                        detected_at=change.detected_at,
                    )
                    session.add(issue)

                await session.commit()
                logger.info("database.scan_report_saved", scan_id=report.scan_id)
        except Exception as e:
            logger.error("database.save_scan_report_failed", error=str(e))

    async def save_health_score(self, score: "HealthScore") -> None:
        """Persist a health score snapshot for time-series trending."""
        if not self._available:
            return
        try:
            engine = await self._get_engine()
            async with AsyncSession(engine) as session:
                row = HealthScoreRow(
                    sandbox=score.sandbox,
                    overall_score=score.overall_score,
                    schema_score=score.schema_score,
                    identity_score=score.identity_score,
                    ingestion_score=score.ingestion_score,
                    grade=score.grade,
                    components=score.components,
                    computed_at=score.computed_at,
                )
                session.add(row)
                await session.commit()
                logger.info("database.health_score_saved", sandbox=score.sandbox)
        except Exception as e:
            logger.error("database.save_health_score_failed", error=str(e))

    # ── Read operations ────────────────────────────────────────────────

    async def get_health_history(
        self,
        sandbox: str,
        hours: int = 24,
    ) -> list[dict[str, Any]]:
        """Fetch health score time series for the last N hours."""
        if not self._available:
            return []
        try:
            engine = await self._get_engine()
            cutoff = datetime.now(timezone.utc) - timedelta(hours=hours)
            async with AsyncSession(engine) as session:
                stmt = (
                    select(HealthScoreRow)
                    .where(
                        HealthScoreRow.sandbox == sandbox,
                        HealthScoreRow.computed_at >= cutoff,
                    )
                    .order_by(HealthScoreRow.computed_at.asc())
                )
                result = await session.execute(stmt)
                rows = result.scalars().all()
                return [
                    {
                        "computed_at": row.computed_at.isoformat(),
                        "overall_score": row.overall_score,
                        "grade": row.grade,
                        "schema_score": row.schema_score,
                        "identity_score": row.identity_score,
                        "ingestion_score": row.ingestion_score,
                    }
                    for row in rows
                ]
        except Exception as e:
            logger.error("database.get_health_history_failed", error=str(e))
            return []

    async def get_open_issues(
        self,
        sandbox: str,
        severity: str | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        """Fetch unresolved governance issues from the database."""
        if not self._available:
            return []
        try:
            engine = await self._get_engine()
            async with AsyncSession(engine) as session:
                stmt = select(GovernanceIssueRow).where(
                    GovernanceIssueRow.sandbox == sandbox,
                    GovernanceIssueRow.resolved_at.is_(None),
                )
                if severity and severity != "all":
                    stmt = stmt.where(GovernanceIssueRow.severity == severity)
                stmt = stmt.order_by(GovernanceIssueRow.detected_at.desc()).limit(limit)
                result = await session.execute(stmt)
                rows = result.scalars().all()
                return [
                    {
                        "schema_id": row.schema_id,
                        "schema_title": row.schema_title,
                        "change_type": row.change_type,
                        "severity": row.severity,
                        "field_path": row.field_path,
                        "description": row.description,
                        "detected_at": row.detected_at.isoformat(),
                    }
                    for row in rows
                ]
        except Exception as e:
            logger.error("database.get_open_issues_failed", error=str(e))
            return []

    async def close(self) -> None:
        if self._engine:
            await self._engine.dispose()
            self._engine = None


# Module-level singleton
db = DatabaseRepository()
