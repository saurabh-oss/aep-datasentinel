"""
PagerDuty Events API v2 integration.

Triggers, acknowledges, and resolves incidents for critical governance events.
Requires PAGERDUTY_ROUTING_KEY in config.

PagerDuty dedup_key: one active incident per (sandbox, event_type) pair so
repeated scans don't spam — they update instead of creating new incidents.
"""

from __future__ import annotations

import hashlib
from typing import Any

import httpx
import structlog

from datasentinel.config import settings

logger = structlog.get_logger(__name__)

_EVENTS_URL = "https://events.pagerduty.com/v2/enqueue"


def _dedup_key(sandbox: str, event_type: str) -> str:
    """Stable, collision-resistant key for incident deduplication."""
    raw = f"datasentinel:{sandbox}:{event_type}"
    return hashlib.sha256(raw.encode()).hexdigest()[:32]


class PagerDutyNotifier:
    """
    Sends critical governance events to PagerDuty via Events API v2.

    Uses trigger/resolve semantics so incidents auto-resolve when health
    returns to normal on the next scan cycle.
    """

    def __init__(self, routing_key: str | None = None) -> None:
        self._routing_key = routing_key or settings.notifications.pagerduty_routing_key

    @property
    def is_configured(self) -> bool:
        return bool(self._routing_key)

    async def _send_event(self, payload: dict[str, Any]) -> None:
        if not self._routing_key:
            logger.debug("pagerduty.not_configured")
            return
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                resp = await client.post(_EVENTS_URL, json=payload)
                resp.raise_for_status()
                data = resp.json()
                logger.info(
                    "pagerduty.sent",
                    event_action=payload.get("event_action"),
                    dedup_key=payload.get("dedup_key"),
                    status=data.get("status"),
                )
        except Exception as e:
            logger.error("pagerduty.send_failed", error=str(e))

    async def trigger(
        self,
        sandbox: str,
        event_type: str,
        summary: str,
        severity: str = "critical",
        details: dict[str, Any] | None = None,
        links: list[dict[str, str]] | None = None,
    ) -> None:
        """
        Trigger (or update) a PagerDuty incident.

        severity: "critical" | "error" | "warning" | "info"
        """
        payload: dict[str, Any] = {
            "routing_key": self._routing_key,
            "event_action": "trigger",
            "dedup_key": _dedup_key(sandbox, event_type),
            "payload": {
                "summary": summary,
                "source": f"datasentinel/{sandbox}",
                "severity": severity,
                "custom_details": {
                    "sandbox": sandbox,
                    "event_type": event_type,
                    **(details or {}),
                },
            },
        }
        if links:
            payload["links"] = links

        await self._send_event(payload)

    async def resolve(self, sandbox: str, event_type: str) -> None:
        """Resolve an open incident when the pillar returns to healthy."""
        payload = {
            "routing_key": self._routing_key,
            "event_action": "resolve",
            "dedup_key": _dedup_key(sandbox, event_type),
        }
        await self._send_event(payload)

    # ── Convenience methods per pillar ─────────────────────────────────

    async def trigger_schema_drift(
        self,
        sandbox: str,
        critical_count: int,
        warning_count: int,
        health_score: float,
    ) -> None:
        await self.trigger(
            sandbox=sandbox,
            event_type="schema_drift",
            summary=(
                f"[DataSentinel] Schema drift in {sandbox}: "
                f"{critical_count} critical, {warning_count} warning changes"
            ),
            severity="critical" if critical_count > 0 else "warning",
            details={
                "critical_changes": critical_count,
                "warning_changes": warning_count,
                "health_score": round(health_score, 1),
            },
        )

    async def resolve_schema_drift(self, sandbox: str) -> None:
        await self.resolve(sandbox, "schema_drift")

    async def trigger_identity_anomaly(
        self,
        sandbox: str,
        anomaly_count: int,
        health_score: float,
    ) -> None:
        await self.trigger(
            sandbox=sandbox,
            event_type="identity_anomaly",
            summary=(
                f"[DataSentinel] Identity graph anomalies in {sandbox}: "
                f"{anomaly_count} anomalies detected"
            ),
            severity="critical",
            details={
                "anomaly_count": anomaly_count,
                "health_score": round(health_score, 1),
            },
        )

    async def resolve_identity_anomaly(self, sandbox: str) -> None:
        await self.resolve(sandbox, "identity_anomaly")

    async def trigger_ingestion_degradation(
        self,
        sandbox: str,
        error_rate: float,
        failed_runs: int,
        health_score: float,
    ) -> None:
        await self.trigger(
            sandbox=sandbox,
            event_type="ingestion_degradation",
            summary=(
                f"[DataSentinel] Ingestion quality degraded in {sandbox}: "
                f"{error_rate:.1%} error rate, {failed_runs} failed runs"
            ),
            severity="critical",
            details={
                "error_rate": round(error_rate, 4),
                "failed_runs": failed_runs,
                "health_score": round(health_score, 1),
            },
        )

    async def resolve_ingestion_degradation(self, sandbox: str) -> None:
        await self.resolve(sandbox, "ingestion_degradation")


# Module-level singleton
pagerduty_notifier = PagerDutyNotifier()
