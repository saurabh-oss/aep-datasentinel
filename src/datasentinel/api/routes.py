"""
DataSentinel REST API.

Provides HTTP endpoints for health checks, drift scans, identity analysis,
and ingestion quality monitoring. Complements the MCP server for traditional
integrations (Grafana, CI/CD pipelines, webhooks).

Metrics are exposed at /metrics for Prometheus scraping.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any

import structlog
from fastapi import FastAPI, HTTPException, Query
from prometheus_client import Counter, Gauge, generate_latest
from starlette.responses import Response

from datasentinel.api.middleware import RequestLoggingMiddleware
from datasentinel.config import settings
from datasentinel.core.alerting import alert_router
from datasentinel.core.health_scorer import health_scorer
from datasentinel.core.identity_analyzer import identity_analyzer
from datasentinel.core.ingestion_monitor import ingestion_monitor
from datasentinel.core.scanner import governance_scanner
from datasentinel.core.schema_drift import drift_detector
from datasentinel.storage import cache, db, event_bus
from datasentinel.storage.event_bus import TOPIC_HEALTH_SCORE, TOPIC_SCHEMA_DRIFT

logger = structlog.get_logger(__name__)

# ── Prometheus metrics ─────────────────────────────────────────────────
SCANS_TOTAL = Counter("datasentinel_scans_total", "Total scan executions", ["sandbox", "type"])
HEALTH_SCORE_GAUGE = Gauge("datasentinel_health_score", "Current health score (0-100)", ["sandbox"])
ISSUES_OPEN = Gauge("datasentinel_issues_open", "Open governance issues", ["sandbox", "severity"])

# ── In-memory state (survives between requests; DB is the persistent store) ──
_state: dict[str, Any] = {"reports": {}, "health": {}, "identity": {}, "ingestion": {}}


@asynccontextmanager
async def lifespan(application: FastAPI):
    """Application startup / shutdown lifecycle."""
    logger.info("api.starting")

    # Attempt storage connections — failures are non-fatal
    await db.check_connection()
    await cache.check_connection()
    await event_bus.check_connection()

    # Start background scan scheduler for the default sandbox
    sandboxes = [settings.aep.sandbox_name]
    await governance_scanner.start(sandboxes)

    yield

    # Cleanup
    await governance_scanner.stop()
    await db.close()
    await cache.close()
    await event_bus.close()
    logger.info("api.shutdown_complete")


app = FastAPI(
    title="DataSentinel API",
    description="AI-Powered Data Quality & Schema Governance Agent for Adobe Experience Platform",
    version="0.1.0",
    lifespan=lifespan,
)
app.add_middleware(RequestLoggingMiddleware)


# ── Health & readiness probes ──────────────────────────────────────────

@app.get("/healthz", tags=["ops"])
async def healthz() -> dict[str, str]:
    """Kubernetes liveness probe."""
    return {"status": "ok"}


@app.get("/readyz", tags=["ops"])
async def readyz() -> dict[str, str]:
    """Kubernetes readiness probe."""
    return {"status": "ready"}


@app.get("/metrics", tags=["ops"])
async def metrics() -> Response:
    """Prometheus metrics scrape endpoint."""
    return Response(content=generate_latest(), media_type="text/plain")


# ── Schema governance ──────────────────────────────────────────────────

@app.post("/api/v1/scan/schema/{sandbox}", tags=["governance"])
async def run_schema_scan(sandbox: str) -> dict[str, Any]:
    """Trigger a schema drift scan for the given AEP sandbox."""
    try:
        report = await drift_detector.run_scan(sandbox)
        _state["reports"][sandbox] = report

        SCANS_TOTAL.labels(sandbox=sandbox, type="schema").inc()
        ISSUES_OPEN.labels(sandbox=sandbox, severity="critical").set(report.critical_count)
        ISSUES_OPEN.labels(sandbox=sandbox, severity="warning").set(report.warning_count)
        ISSUES_OPEN.labels(sandbox=sandbox, severity="info").set(report.info_count)

        # Persist asynchronously — non-blocking, failure-safe
        await db.save_scan_report(report)
        await cache.set_schema_snapshot(sandbox, report.to_dict())

        if report.critical_count > 0 or report.warning_count > 0:
            await event_bus.publish(TOPIC_SCHEMA_DRIFT, {
                "sandbox": sandbox,
                "scan_id": report.scan_id,
                "critical": report.critical_count,
                "warning": report.warning_count,
            })

        # Recompute health and fire alerts after schema scan
        health = health_scorer.compute(
            sandbox=sandbox,
            drift_report=report,
            identity_report=_state["identity"].get(sandbox),
            ingestion_report=_state["ingestion"].get(sandbox),
        )
        _state["health"][sandbox] = health
        HEALTH_SCORE_GAUGE.labels(sandbox=sandbox).set(health.overall_score)
        await db.save_health_score(health)
        await cache.set_health_score(sandbox, health.to_dict())
        await alert_router.route_schema_drift(sandbox, report, health)

        return report.to_dict()
    except Exception as e:
        logger.error("api.schema_scan_failed", sandbox=sandbox, error=str(e))
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/v1/issues/{sandbox}", tags=["governance"])
async def list_issues(
    sandbox: str,
    severity: str = Query(default="all", enum=["critical", "warning", "info", "all"]),
) -> dict[str, Any]:
    """List open governance issues for a sandbox, optionally filtered by severity."""
    report = _state["reports"].get(sandbox)
    if not report:
        raise HTTPException(status_code=404, detail=f"No scan data for sandbox '{sandbox}'")

    issues = report.to_dict()["changes"]
    if severity != "all":
        issues = [i for i in issues if i["severity"] == severity]

    return {"sandbox": sandbox, "total": len(issues), "filter": severity, "issues": issues}


# ── Identity graph ─────────────────────────────────────────────────────

@app.post("/api/v1/scan/identity/{sandbox}", tags=["governance"])
async def run_identity_scan(sandbox: str) -> dict[str, Any]:
    """Trigger an identity graph health scan for the given sandbox."""
    try:
        report = await identity_analyzer.analyze(sandbox)
        _state["identity"][sandbox] = report
        SCANS_TOTAL.labels(sandbox=sandbox, type="identity").inc()

        health = health_scorer.compute(
            sandbox=sandbox,
            drift_report=_state["reports"].get(sandbox),
            identity_report=report,
            ingestion_report=_state["ingestion"].get(sandbox),
        )
        _state["health"][sandbox] = health
        HEALTH_SCORE_GAUGE.labels(sandbox=sandbox).set(health.overall_score)
        await db.save_health_score(health)
        await cache.set_health_score(sandbox, health.to_dict())
        await alert_router.route_identity(sandbox, report, health)

        return report.to_dict()
    except Exception as e:
        logger.error("api.identity_scan_failed", sandbox=sandbox, error=str(e))
        raise HTTPException(status_code=500, detail=str(e))


# ── Ingestion quality ──────────────────────────────────────────────────

@app.post("/api/v1/scan/ingestion/{sandbox}", tags=["governance"])
async def run_ingestion_scan(
    sandbox: str,
    flow_ids: list[str] | None = None,
) -> dict[str, Any]:
    """
    Trigger an ingestion quality scan for the given sandbox.

    Optionally accepts a list of specific dataflow IDs via the request body;
    if omitted, DataSentinel auto-discovers up to 10 flows.
    """
    try:
        report = await ingestion_monitor.analyze(sandbox, flow_ids)
        _state["ingestion"][sandbox] = report
        SCANS_TOTAL.labels(sandbox=sandbox, type="ingestion").inc()

        health = health_scorer.compute(
            sandbox=sandbox,
            drift_report=_state["reports"].get(sandbox),
            identity_report=_state["identity"].get(sandbox),
            ingestion_report=report,
        )
        _state["health"][sandbox] = health
        HEALTH_SCORE_GAUGE.labels(sandbox=sandbox).set(health.overall_score)
        await db.save_health_score(health)
        await cache.set_health_score(sandbox, health.to_dict())
        await alert_router.route_ingestion(sandbox, report, health)

        return report.to_dict()
    except Exception as e:
        logger.error("api.ingestion_scan_failed", sandbox=sandbox, error=str(e))
        raise HTTPException(status_code=500, detail=str(e))


# ── Health score ───────────────────────────────────────────────────────

@app.get("/api/v1/health/{sandbox}", tags=["governance"])
async def get_health_score(sandbox: str) -> dict[str, Any]:
    """
    Return the composite data health score (0-100) for a sandbox.

    Uses the most recent scan data available in memory. Run a schema scan
    first to get a score reflecting current state.
    """
    drift_report = _state["reports"].get(sandbox)
    score = health_scorer.compute(
        sandbox=sandbox,
        drift_report=drift_report,
        identity_report=_state["identity"].get(sandbox),
        ingestion_report=_state["ingestion"].get(sandbox),
    )
    _state["health"][sandbox] = score

    HEALTH_SCORE_GAUGE.labels(sandbox=sandbox).set(score.overall_score)

    await db.save_health_score(score)
    await cache.set_health_score(sandbox, score.to_dict())
    await event_bus.publish(TOPIC_HEALTH_SCORE, {
        "sandbox": sandbox,
        "overall_score": score.overall_score,
        "grade": score.grade,
    })

    result = score.to_dict()
    result["grade"] = score.grade
    return result


@app.get("/api/v1/health/{sandbox}/history", tags=["governance"])
async def get_health_history(
    sandbox: str,
    hours: int = Query(default=24, ge=1, le=168),
) -> dict[str, Any]:
    """Return health score time-series for the last N hours (requires DB)."""
    history = await db.get_health_history(sandbox, hours=hours)
    return {"sandbox": sandbox, "hours": hours, "data_points": len(history), "history": history}
