"""
Composite health score calculator.

Combines schema drift, identity graph health, and ingestion quality
into a single 0-100 health score with weighted components.

Weights (Phase 1 defaults — tunable via config in Phase 4):
    Schema governance : 40%   (most impactful on downstream systems)
    Identity health   : 35%   (directly affects audience accuracy)
    Ingestion quality : 25%   (operational reliability)
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

import structlog

from datasentinel.core.schema_drift import DriftReport, Severity

if TYPE_CHECKING:
    from datasentinel.core.identity_analyzer import GraphHealthReport
    from datasentinel.core.ingestion_monitor import IngestionHealthReport

logger = structlog.get_logger(__name__)


@dataclass
class HealthScore:
    """Composite data health score for a sandbox."""

    sandbox: str
    overall_score: float        # 0-100
    schema_score: float
    identity_score: float
    ingestion_score: float
    computed_at: datetime
    components: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "sandbox": self.sandbox,
            "overall_score": round(self.overall_score, 1),
            "components": {
                "schema_governance": round(self.schema_score, 1),
                "identity_health": round(self.identity_score, 1),
                "ingestion_quality": round(self.ingestion_score, 1),
            },
            "computed_at": self.computed_at.isoformat(),
            "details": self.components,
        }

    @property
    def grade(self) -> str:
        if self.overall_score >= 90:
            return "A"
        if self.overall_score >= 80:
            return "B"
        if self.overall_score >= 70:
            return "C"
        if self.overall_score >= 60:
            return "D"
        return "F"


class HealthScorer:
    """Aggregates governance signals from all three pillars into a single score."""

    WEIGHTS = {
        "schema": 0.40,
        "identity": 0.35,
        "ingestion": 0.25,
    }

    # ── Pillar scorers ─────────────────────────────────────────────────

    def compute_schema_score(
        self,
        drift_report: DriftReport | None,
    ) -> tuple[float, dict[str, Any]]:
        """Score schema health from a drift report (100 = perfect)."""
        if drift_report is None:
            return 100.0, {"status": "no_scan_data"}

        score = 100.0
        deductions: dict[str, float] = {}

        if drift_report.critical_count > 0:
            penalty = min(drift_report.critical_count * 15, 60)
            score -= penalty
            deductions["critical_changes"] = penalty

        if drift_report.warning_count > 0:
            penalty = min(drift_report.warning_count * 5, 25)
            score -= penalty
            deductions["warning_changes"] = penalty

        if drift_report.info_count > 0:
            penalty = min(drift_report.info_count * 1, 10)
            score -= penalty
            deductions["info_changes"] = penalty

        return max(0.0, score), {
            "schemas_scanned": drift_report.schemas_scanned,
            "total_changes": len(drift_report.changes),
            "deductions": deductions,
        }

    def compute_identity_score(
        self,
        identity_report: "GraphHealthReport | None" = None,
    ) -> tuple[float, dict[str, Any]]:
        """Score identity graph health from a GraphHealthReport."""
        if identity_report is None:
            return 100.0, {"status": "no_scan_data"}

        return identity_report.health_score, {
            "namespaces_checked": identity_report.namespaces_checked,
            "clusters_sampled": identity_report.total_clusters_sampled,
            "anomaly_count": len(identity_report.anomalies),
            "avg_cluster_size": identity_report.avg_cluster_size,
        }

    def compute_ingestion_score(
        self,
        ingestion_report: "IngestionHealthReport | None" = None,
    ) -> tuple[float, dict[str, Any]]:
        """Score ingestion quality from an IngestionHealthReport."""
        if ingestion_report is None:
            return 100.0, {"status": "no_scan_data"}

        return ingestion_report.health_score, {
            "dataflows_checked": ingestion_report.dataflows_checked,
            "aggregate_error_rate": round(ingestion_report.aggregate_error_rate, 4),
            "failed_runs": ingestion_report.failed_runs,
            "total_runs": ingestion_report.total_runs,
            "anomaly_count": len(ingestion_report.anomalies),
        }

    # ── Main entry point ───────────────────────────────────────────────

    def compute(
        self,
        sandbox: str,
        drift_report: DriftReport | None = None,
        identity_report: "GraphHealthReport | None" = None,
        ingestion_report: "IngestionHealthReport | None" = None,
    ) -> HealthScore:
        """
        Compute the composite health score from the latest scan results.

        Any pillar without scan data defaults to 100 (optimistic assumption
        for unchecked dimensions — run the relevant scan first for accuracy).
        """
        schema_score, schema_details = self.compute_schema_score(drift_report)
        identity_score, identity_details = self.compute_identity_score(identity_report)
        ingestion_score, ingestion_details = self.compute_ingestion_score(ingestion_report)

        overall = (
            schema_score * self.WEIGHTS["schema"]
            + identity_score * self.WEIGHTS["identity"]
            + ingestion_score * self.WEIGHTS["ingestion"]
        )

        health = HealthScore(
            sandbox=sandbox,
            overall_score=overall,
            schema_score=schema_score,
            identity_score=identity_score,
            ingestion_score=ingestion_score,
            computed_at=datetime.now(timezone.utc),
            components={
                "schema": schema_details,
                "identity": identity_details,
                "ingestion": ingestion_details,
                "weights": self.WEIGHTS,
            },
        )

        logger.info(
            "health_scorer.computed",
            sandbox=sandbox,
            overall=round(overall, 1),
            schema=round(schema_score, 1),
            identity=round(identity_score, 1),
            ingestion=round(ingestion_score, 1),
            grade=health.grade,
        )

        return health


# Module-level singleton
health_scorer = HealthScorer()
