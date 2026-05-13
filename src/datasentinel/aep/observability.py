"""
AEP Observability Insights & Data Ingestion monitoring client.

Tracks dataflow runs, batch ingestion errors, and streaming health.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any

import httpx
import structlog

from datasentinel.aep.auth import auth_client
from datasentinel.config import settings

logger = structlog.get_logger(__name__)


@dataclass
class DataflowRun:
    """A single dataflow execution result."""

    run_id: str
    flow_id: str
    status: str  # "success", "partial_success", "failed"
    records_received: int
    records_failed: int
    started_at: datetime | None
    completed_at: datetime | None
    errors: list[dict[str, Any]]


@dataclass
class IngestionMetrics:
    """Aggregated ingestion health metrics."""

    total_runs: int
    successful_runs: int
    failed_runs: int
    total_records: int
    failed_records: int
    error_rate: float
    top_errors: list[dict[str, Any]]


class ObservabilityClient:
    """
    Client for AEP Flow Service and Observability Insights APIs.

    Monitors dataflow health, ingestion error patterns, and batch diagnostics.
    """

    def __init__(self) -> None:
        self._http_client: httpx.AsyncClient | None = None

    async def _get_client(self) -> httpx.AsyncClient:
        if self._http_client is None or self._http_client.is_closed:
            self._http_client = httpx.AsyncClient(
                base_url=settings.aep.platform_endpoint,
                timeout=60.0,
            )
        return self._http_client

    async def _request(
        self,
        method: str,
        path: str,
        sandbox: str | None = None,
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        client = await self._get_client()
        headers = await auth_client.get_headers(sandbox)

        logger.debug("observability.request", method=method, path=path)
        response = await client.request(method, path, headers=headers, params=params)
        response.raise_for_status()
        return response.json()

    # ── Dataflow monitoring ────────────────────────────────────────────

    async def list_dataflow_runs(
        self,
        flow_id: str,
        sandbox: str | None = None,
        limit: int = 20,
    ) -> list[DataflowRun]:
        """Get recent runs for a specific dataflow."""
        data = await self._request(
            "GET",
            f"/data/foundation/flowservice/runs",
            sandbox=sandbox,
            params={
                "property": f"flowId=={flow_id}",
                "orderby": "-createdAt",
                "limit": limit,
            },
        )

        runs = []
        for item in data.get("items", []):
            metrics = item.get("metrics", {})
            runs.append(
                DataflowRun(
                    run_id=item.get("id", ""),
                    flow_id=flow_id,
                    status=item.get("status", "unknown"),
                    records_received=metrics.get("recordsReceived", 0),
                    records_failed=metrics.get("recordsFailed", 0),
                    started_at=self._parse_dt(item.get("createdAt")),
                    completed_at=self._parse_dt(item.get("updatedAt")),
                    errors=item.get("errors", []),
                )
            )

        logger.info("observability.listed_runs", flow_id=flow_id, count=len(runs))
        return runs

    async def get_batch_diagnostics(
        self,
        batch_id: str,
        sandbox: str | None = None,
    ) -> dict[str, Any]:
        """Get detailed error diagnostics for a failed batch."""
        return await self._request(
            "GET",
            f"/data/foundation/export/batches/{batch_id}/diagnostics",
            sandbox=sandbox,
        )

    async def list_dataflows(
        self,
        sandbox: str | None = None,
    ) -> list[dict[str, Any]]:
        """List all dataflows in the sandbox."""
        data = await self._request(
            "GET",
            "/data/foundation/flowservice/flows",
            sandbox=sandbox,
            params={"limit": 100},
        )
        return data.get("items", [])

    # ── Aggregation helpers ────────────────────────────────────────────

    async def compute_ingestion_metrics(
        self,
        flow_id: str,
        sandbox: str | None = None,
        lookback_runs: int = 50,
    ) -> IngestionMetrics:
        """Compute aggregated ingestion health metrics for a dataflow."""
        runs = await self.list_dataflow_runs(flow_id, sandbox, limit=lookback_runs)

        total = len(runs)
        successful = sum(1 for r in runs if r.status == "success")
        failed = sum(1 for r in runs if r.status == "failed")
        total_records = sum(r.records_received for r in runs)
        failed_records = sum(r.records_failed for r in runs)

        # Aggregate error types
        error_counts: dict[str, int] = {}
        for run in runs:
            for error in run.errors:
                error_type = error.get("type", error.get("code", "UNKNOWN"))
                error_counts[error_type] = error_counts.get(error_type, 0) + 1

        top_errors = sorted(
            [{"type": k, "count": v} for k, v in error_counts.items()],
            key=lambda x: x["count"],
            reverse=True,
        )[:10]

        error_rate = failed_records / total_records if total_records > 0 else 0.0

        return IngestionMetrics(
            total_runs=total,
            successful_runs=successful,
            failed_runs=failed,
            total_records=total_records,
            failed_records=failed_records,
            error_rate=error_rate,
            top_errors=top_errors,
        )

    # ── Utilities ──────────────────────────────────────────────────────

    @staticmethod
    def _parse_dt(value: str | None) -> datetime | None:
        if not value:
            return None
        try:
            return datetime.fromisoformat(value.replace("Z", "+00:00"))
        except (ValueError, AttributeError):
            return None

    async def close(self) -> None:
        if self._http_client and not self._http_client.is_closed:
            await self._http_client.aclose()


# Module-level singleton
observability_client = ObservabilityClient()
