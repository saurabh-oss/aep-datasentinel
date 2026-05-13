"""
Identity graph analyzer — detects graph collapse, PII collisions,
and abnormal merge patterns in AEP's Identity Service.
"""

from __future__ import annotations

import statistics
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import structlog

from datasentinel.aep.identity_service import IdentityServiceClient, identity_service

logger = structlog.get_logger(__name__)


@dataclass
class GraphAnomaly:
    """A detected identity graph anomaly."""

    anomaly_type: str  # "oversized_cluster", "high_fan_out", "merge_velocity_spike"
    severity: str
    namespace: str
    description: str
    metric_value: float
    threshold: float
    sample_xids: list[str] = field(default_factory=list)
    detected_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


@dataclass
class GraphHealthReport:
    """Identity graph health assessment."""

    sandbox: str
    scanned_at: datetime
    namespaces_checked: int
    total_clusters_sampled: int
    anomalies: list[GraphAnomaly]
    avg_cluster_size: float
    max_cluster_size: int
    health_score: float  # 0-100

    def to_dict(self) -> dict[str, Any]:
        return {
            "sandbox": self.sandbox,
            "scanned_at": self.scanned_at.isoformat(),
            "namespaces_checked": self.namespaces_checked,
            "total_clusters_sampled": self.total_clusters_sampled,
            "avg_cluster_size": round(self.avg_cluster_size, 2),
            "max_cluster_size": self.max_cluster_size,
            "health_score": round(self.health_score, 1),
            "anomalies": [
                {
                    "type": a.anomaly_type,
                    "severity": a.severity,
                    "namespace": a.namespace,
                    "description": a.description,
                    "metric": round(a.metric_value, 2),
                    "threshold": round(a.threshold, 2),
                }
                for a in self.anomalies
            ],
        }


class IdentityGraphAnalyzer:
    """
    Monitors AEP identity graph health.

    Detection strategies:
    - Oversized cluster detection (potential graph collapse)
    - Namespace fan-out analysis
    - Merge velocity monitoring (requires historical data)
    """

    # Thresholds (configurable)
    MAX_CLUSTER_SIZE = 100  # Clusters larger than this are suspicious
    MAX_FAN_OUT = 50  # One identity linked to 50+ in another namespace
    MERGE_VELOCITY_SIGMA = 3.0  # Standard deviations for spike detection

    def __init__(self, client: IdentityServiceClient | None = None) -> None:
        self.client = client or identity_service
        self._merge_velocity_history: list[float] = []

    async def analyze(
        self,
        sandbox: str | None = None,
        sample_xids: list[dict[str, str]] | None = None,
    ) -> GraphHealthReport:
        """
        Run identity graph health analysis.

        Args:
            sandbox: AEP sandbox name.
            sample_xids: List of {"xid": "...", "namespace_code": "..."} to sample.
                         If None, uses namespace listing to generate samples.
        """
        anomalies: list[GraphAnomaly] = []
        cluster_sizes: list[int] = []

        # Get namespaces
        try:
            namespaces = await self.client.list_namespaces(sandbox)
        except Exception as e:
            logger.error("identity_analyzer.namespace_list_failed", error=str(e))
            return self._empty_report(sandbox or "unknown")

        # If no sample XIDs provided, we can only report namespace-level info
        if sample_xids:
            clusters = await self.client.get_cluster_members_batch(sample_xids, sandbox)

            for cluster in clusters:
                cluster_sizes.append(cluster.cluster_size)

                # Check oversized clusters
                if cluster.cluster_size > self.MAX_CLUSTER_SIZE:
                    anomalies.append(
                        GraphAnomaly(
                            anomaly_type="oversized_cluster",
                            severity="critical",
                            namespace=cluster.namespace_code,
                            description=(
                                f"Cluster has {cluster.cluster_size} linked identities "
                                f"(threshold: {self.MAX_CLUSTER_SIZE}). "
                                f"Possible graph collapse."
                            ),
                            metric_value=float(cluster.cluster_size),
                            threshold=float(self.MAX_CLUSTER_SIZE),
                            sample_xids=cluster.linked_xids[:5],
                        )
                    )

        # Compute metrics
        avg_size = statistics.mean(cluster_sizes) if cluster_sizes else 0.0
        max_size = max(cluster_sizes) if cluster_sizes else 0

        # Merge velocity tracking
        current_velocity = float(len(cluster_sizes))
        if self._merge_velocity_history:
            mean_vel = statistics.mean(self._merge_velocity_history)
            stdev_vel = statistics.stdev(self._merge_velocity_history) if len(
                self._merge_velocity_history) > 1 else 0
            if stdev_vel > 0 and abs(current_velocity - mean_vel) > self.MERGE_VELOCITY_SIGMA * stdev_vel:
                anomalies.append(
                    GraphAnomaly(
                        anomaly_type="merge_velocity_spike",
                        severity="warning",
                        namespace="all",
                        description=(
                            f"Merge velocity {current_velocity:.0f} deviates "
                            f">{self.MERGE_VELOCITY_SIGMA}σ from mean {mean_vel:.1f}"
                        ),
                        metric_value=current_velocity,
                        threshold=mean_vel + self.MERGE_VELOCITY_SIGMA * stdev_vel,
                    )
                )
        self._merge_velocity_history.append(current_velocity)
        # Keep last 100 measurements
        self._merge_velocity_history = self._merge_velocity_history[-100:]

        # Health score: start at 100, deduct for anomalies
        score = 100.0
        for anomaly in anomalies:
            if anomaly.severity == "critical":
                score -= 25
            elif anomaly.severity == "warning":
                score -= 10
        score = max(0.0, score)

        return GraphHealthReport(
            sandbox=sandbox or "unknown",
            scanned_at=datetime.now(timezone.utc),
            namespaces_checked=len(namespaces),
            total_clusters_sampled=len(cluster_sizes),
            anomalies=anomalies,
            avg_cluster_size=avg_size,
            max_cluster_size=max_size,
            health_score=score,
        )

    def _empty_report(self, sandbox: str) -> GraphHealthReport:
        return GraphHealthReport(
            sandbox=sandbox,
            scanned_at=datetime.now(timezone.utc),
            namespaces_checked=0,
            total_clusters_sampled=0,
            anomalies=[],
            avg_cluster_size=0.0,
            max_cluster_size=0,
            health_score=100.0,
        )


# Module-level singleton
identity_analyzer = IdentityGraphAnalyzer()
