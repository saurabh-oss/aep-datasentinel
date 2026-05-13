"""
Background scan scheduler.

Runs continuous governance scans on a configurable interval per pillar:
  - Schema drift:     every settings.scan.schema_scan_interval_minutes
  - Identity graph:   every settings.scan.identity_scan_interval_minutes
  - Ingestion quality: every settings.scan.ingestion_scan_interval_minutes

After each pillar scan the health score is recomputed and alerts routed.
Designed to run as asyncio tasks inside the FastAPI lifespan or MCP server.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any

import structlog

from datasentinel.config import settings
from datasentinel.core.alerting import alert_router
from datasentinel.core.health_scorer import HealthScore, health_scorer
from datasentinel.core.identity_analyzer import GraphHealthReport, identity_analyzer
from datasentinel.core.ingestion_monitor import IngestionHealthReport, ingestion_monitor
from datasentinel.core.schema_drift import DriftReport, drift_detector
from datasentinel.storage import cache, db, event_bus
from datasentinel.storage.event_bus import TOPIC_HEALTH_SCORE

logger = structlog.get_logger(__name__)


class SandboxScanner:
    """
    Per-sandbox scan state and execution logic.

    Holds the latest report for each pillar so the health scorer always has
    fresh data from every dimension even when scans run at different intervals.
    """

    def __init__(self, sandbox: str) -> None:
        self.sandbox = sandbox
        self.last_drift_report: DriftReport | None = None
        self.last_identity_report: GraphHealthReport | None = None
        self.last_ingestion_report: IngestionHealthReport | None = None
        self.last_health_score: HealthScore | None = None
        self.last_scan_at: dict[str, datetime] = {}

    async def run_schema_scan(self) -> DriftReport:
        logger.info("scanner.schema_scan.start", sandbox=self.sandbox)
        report = await drift_detector.run_scan(self.sandbox)
        self.last_drift_report = report
        self.last_scan_at["schema"] = datetime.now(timezone.utc)

        await db.save_scan_report(report)
        await cache.set_schema_snapshot(self.sandbox, report.to_dict())

        logger.info(
            "scanner.schema_scan.done",
            sandbox=self.sandbox,
            critical=report.critical_count,
            warning=report.warning_count,
        )
        return report

    async def run_identity_scan(self) -> GraphHealthReport:
        logger.info("scanner.identity_scan.start", sandbox=self.sandbox)
        report = await identity_analyzer.analyze(self.sandbox)
        self.last_identity_report = report
        self.last_scan_at["identity"] = datetime.now(timezone.utc)
        logger.info(
            "scanner.identity_scan.done",
            sandbox=self.sandbox,
            anomalies=len(report.anomalies),
        )
        return report

    async def run_ingestion_scan(self) -> IngestionHealthReport:
        logger.info("scanner.ingestion_scan.start", sandbox=self.sandbox)
        report = await ingestion_monitor.analyze(self.sandbox)
        self.last_ingestion_report = report
        self.last_scan_at["ingestion"] = datetime.now(timezone.utc)
        logger.info(
            "scanner.ingestion_scan.done",
            sandbox=self.sandbox,
            anomalies=len(report.anomalies),
            error_rate=round(report.aggregate_error_rate, 4),
        )
        return report

    async def compute_and_persist_health(self) -> HealthScore:
        previous_score = (
            self.last_health_score.overall_score if self.last_health_score else None
        )
        score = health_scorer.compute(
            sandbox=self.sandbox,
            drift_report=self.last_drift_report,
            identity_report=self.last_identity_report,
            ingestion_report=self.last_ingestion_report,
        )
        self.last_health_score = score

        await db.save_health_score(score)
        await cache.set_health_score(self.sandbox, score.to_dict())
        await event_bus.publish(TOPIC_HEALTH_SCORE, {
            "sandbox": self.sandbox,
            "overall_score": score.overall_score,
            "grade": score.grade,
        })
        await alert_router.route_health_score(self.sandbox, score, previous_score)
        return score

    def to_status_dict(self) -> dict[str, Any]:
        return {
            "sandbox": self.sandbox,
            "last_scan_at": {k: v.isoformat() for k, v in self.last_scan_at.items()},
            "health_score": (
                self.last_health_score.overall_score
                if self.last_health_score else None
            ),
            "grade": self.last_health_score.grade if self.last_health_score else None,
        }


class GovernanceScanner:
    """
    Orchestrates background scans for one or more sandboxes.

    Spawn via GovernanceScanner.start(sandboxes) in the application lifespan.
    Call stop() on shutdown to cancel all tasks cleanly.
    """

    def __init__(self) -> None:
        self._scanners: dict[str, SandboxScanner] = {}
        self._tasks: list[asyncio.Task[None]] = []
        self._running = False

    def get_scanner(self, sandbox: str) -> SandboxScanner:
        if sandbox not in self._scanners:
            self._scanners[sandbox] = SandboxScanner(sandbox)
        return self._scanners[sandbox]

    def all_status(self) -> list[dict[str, Any]]:
        return [s.to_status_dict() for s in self._scanners.values()]

    async def start(self, sandboxes: list[str]) -> None:
        """Start background scan loops for each sandbox."""
        if self._running:
            return
        self._running = True
        drift_detector.load_rules()

        for sandbox in sandboxes:
            scanner = self.get_scanner(sandbox)
            self._tasks.extend([
                asyncio.create_task(self._schema_loop(scanner), name=f"schema:{sandbox}"),
                asyncio.create_task(self._identity_loop(scanner), name=f"identity:{sandbox}"),
                asyncio.create_task(self._ingestion_loop(scanner), name=f"ingestion:{sandbox}"),
            ])
            logger.info("scanner.started", sandbox=sandbox)

    async def stop(self) -> None:
        """Cancel all scan tasks and wait for them to finish."""
        self._running = False
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        logger.info("scanner.stopped")

    # ── Per-pillar loops ───────────────────────────────────────────────

    async def _schema_loop(self, scanner: SandboxScanner) -> None:
        interval = settings.scan.schema_scan_interval_minutes * 60
        while self._running:
            try:
                report = await scanner.run_schema_scan()
                score = await scanner.compute_and_persist_health()
                await alert_router.route_schema_drift(scanner.sandbox, report, score)
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("scanner.schema_loop_error", sandbox=scanner.sandbox, error=str(e))
            await asyncio.sleep(interval)

    async def _identity_loop(self, scanner: SandboxScanner) -> None:
        interval = settings.scan.identity_scan_interval_minutes * 60
        # Stagger identity loop by 10s to avoid thundering-herd on startup
        await asyncio.sleep(10)
        while self._running:
            try:
                report = await scanner.run_identity_scan()
                score = await scanner.compute_and_persist_health()
                await alert_router.route_identity(scanner.sandbox, report, score)
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("scanner.identity_loop_error", sandbox=scanner.sandbox, error=str(e))
            await asyncio.sleep(interval)

    async def _ingestion_loop(self, scanner: SandboxScanner) -> None:
        interval = settings.scan.ingestion_scan_interval_minutes * 60
        # Stagger ingestion loop by 20s
        await asyncio.sleep(20)
        while self._running:
            try:
                report = await scanner.run_ingestion_scan()
                score = await scanner.compute_and_persist_health()
                await alert_router.route_ingestion(scanner.sandbox, report, score)
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("scanner.ingestion_loop_error", sandbox=scanner.sandbox, error=str(e))
            await asyncio.sleep(interval)


# Module-level singleton
governance_scanner = GovernanceScanner()
