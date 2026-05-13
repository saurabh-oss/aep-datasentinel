"""
Composite health score calculator.

Combines schema drift, identity graph health, and ingestion quality
into a single 0-100 health score with weighted components.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import structlog

from datasentinel.core.schema_drift import DriftReport, Severity

logger = structlog.get_logger(__name__)


@dataclass
class HealthScore:
    """Composite data health score for a sandbox."""

    sandbox: str
    overall_score: float  # 0-100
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
        """Letter grade based on score."""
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
    """
    Aggregates signals from all governance pillars into a single score.

    Weights:
        - Schema governance: 40% (most impactful on downstream systems)
        - Identity health:   35% (directly affects audience accuracy)
        - Ingestion quality:  25% (operational reliability)
    """

    WEIGHTS = {
        "schema": 0.40,
        "identity": 0.35,
        "ingestion": 0.25,
    }

    def compute_schema_score(self, drift_report: DriftReport | None) -> tuple[float, dict[str, Any]]:
        """Score schema health from a drift report (100 = perfect)."""
        if drift_report is None:
            return 100.0, {"status": "no_scan_data"}

        score = 100.0
        deductions: dict[str, float] = {}

        # Each critical issue deducts 15 points
        if drift_report.critical_count > 0:
            penalty = min(drift_report.critical_count * 15, 60)
            score -= penalty
            deductions["critical_changes"] = penalty

        # Each warning deducts 5 points
        if drift_report.warning_count > 0:
            penalty = min(drift_report.warning_count * 5, 25)
            score -= penalty
            deductions["warning_changes"] = penalty

        # Info changes have minimal impact (1 point each, max 10)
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
        identity_health: float | None = None,
        anomaly_count: int = 0,
    ) -> tuple[float, dict[str, Any]]:
        """Score identity graph health."""
        if identity_health is not None:
            return identity_health, {"anomaly_count": anomaly_count}
        return 100.0, {"status": "no_scan_data"}

    def compute_ingestion_score(
        self,
        error_rate: float | None = None,
        failed_runs: int = 0,
        total_runs: int = 0,
    ) -> tuple[float, dict[str, Any]]:
        """Score ingestion quality based on error rate and run success rate."""
        if total_runs == 0:
            return 100.0, {"status": "no_ingestion_data"}

        score = 100.0

        # Error rate penalty (each 1% error rate = -5 points)
        if error_rate and error_rate > 0:
            error_penalty = min(error_rate * 500, 50)  # 10% error rate = -50
            score -= error_penalty

        # Run failure penalty
        if failed_runs > 0:
            failure_rate = failed_runs / total_runs
            failure_penalty = min(failure_rate * 100, 40)
            score -= failure_penalty

        return max(0.0, score), {
            "error_rate": round(error_rate or 0.0, 4),
            "failed_runs": failed_runs,
            "total_runs": total_runs,
        }

    def compute(
        self,
        sandbox: str,
        drift_report: DriftReport | None = None,
        identity_health: float | None = None,
        identity_anomalies: int = 0,
        ingestion_error_rate: float | None = None,
        ingestion_failed_runs: int = 0,
        ingestion_total_runs: int = 0,
    ) -> HealthScore:
        """Compute the composite health score."""
        schema_score, schema_details = self.compute_schema_score(drift_report)
        identity_score, identity_details = self.compute_identity_score(
            identity_health, identity_anomalies
        )
        ingestion_score, ingestion_details = self.compute_ingestion_score(
            ingestion_error_rate, ingestion_failed_runs, ingestion_total_runs
        )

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
            grade=health.grade,
        )

        return health


# Module-level singleton
health_scorer = HealthScorer()
