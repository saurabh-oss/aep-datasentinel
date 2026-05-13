"""
Ingestion quality monitor.

Analyzes dataflow run history and flags error rate anomalies, run failures,
and volume anomalies. Uses Isolation Forest (Phase 2) when enough historical
data is available, with rolling z-score as the cold-start fallback.
"""

from __future__ import annotations

import statistics
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import structlog

from datasentinel.aep.observability import ObservabilityClient, observability_client
from datasentinel.models.anomaly_detector import VolumeAnomalyDetector

logger = structlog.get_logger(__name__)

# Detection thresholds — Phase 2: load from breaking_changes.yaml thresholds block
_CRITICAL_ERROR_RATE: float = 0.05    # 5% of records failed
_WARNING_ERROR_RATE: float = 0.01     # 1%
_CRITICAL_FAILURE_RATE: float = 0.20  # 20% of runs failed
_WARNING_FAILURE_RATE: float = 0.05   # 5%
_VOLUME_DROP_SIGMA: float = 2.0       # z-score threshold for volume drop


@dataclass
class IngestionAnomaly:
    """A detected ingestion quality anomaly."""

    anomaly_type: str   # "high_error_rate" | "high_run_failure_rate" | "volume_drop"
    severity: str       # "critical" | "warning"
    flow_id: str
    description: str
    metric_value: float
    threshold: float
    detected_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


@dataclass
class IngestionHealthReport:
    """Aggregated ingestion quality assessment for a sandbox."""

    sandbox: str
    scanned_at: datetime
    dataflows_checked: int
    anomalies: list[IngestionAnomaly]
    aggregate_error_rate: float
    failed_runs: int
    total_runs: int
    health_score: float
    top_error_types: list[dict[str, Any]]

    def to_dict(self) -> dict[str, Any]:
        return {
            "sandbox": self.sandbox,
            "scanned_at": self.scanned_at.isoformat(),
            "dataflows_checked": self.dataflows_checked,
            "aggregate_error_rate": round(self.aggregate_error_rate, 4),
            "failed_runs": self.failed_runs,
            "total_runs": self.total_runs,
            "health_score": round(self.health_score, 1),
            "top_error_types": self.top_error_types,
            "anomalies": [
                {
                    "type": a.anomaly_type,
                    "severity": a.severity,
                    "flow_id": a.flow_id,
                    "description": a.description,
                    "metric": round(a.metric_value, 4),
                    "threshold": round(a.threshold, 4),
                    "detected_at": a.detected_at.isoformat(),
                }
                for a in self.anomalies
            ],
        }


class IngestionMonitor:
    """
    Monitors dataflow ingestion health across a sandbox.

    Workflow:
        1. Discover (or accept) a list of dataflow IDs.
        2. For each flow, compute aggregated metrics over the last N runs.
        3. Apply threshold checks and rolling z-score volume check.
        4. Return an IngestionHealthReport.
    """

    def __init__(self, client: ObservabilityClient | None = None) -> None:
        self.client = client or observability_client
        self._volume_history: dict[str, list[int]] = {}
        # One Isolation Forest detector per flow; trained after 20 observations
        self._detectors: dict[str, VolumeAnomalyDetector] = {}

    async def analyze(
        self,
        sandbox: str,
        flow_ids: list[str] | None = None,
        max_flows: int = 10,
    ) -> IngestionHealthReport:
        """
        Run ingestion quality analysis for a sandbox.

        Args:
            sandbox:   AEP sandbox name.
            flow_ids:  Specific flow IDs to analyze; auto-discovered if None.
            max_flows: Cap on auto-discovered flows to control API call volume.
        """
        anomalies: list[IngestionAnomaly] = []
        agg_failed_runs = agg_total_runs = agg_failed_records = agg_total_records = 0
        error_type_agg: dict[str, int] = {}
        flows_checked = 0

        if flow_ids is None:
            try:
                flows = await self.client.list_dataflows(sandbox)
                flow_ids = [f.get("id", "") for f in flows if f.get("id")][:max_flows]
            except Exception as e:
                logger.error("ingestion_monitor.list_flows_failed", sandbox=sandbox, error=str(e))
                return self._empty_report(sandbox)

        for flow_id in flow_ids:
            if not flow_id:
                continue
            try:
                metrics = await self.client.compute_ingestion_metrics(flow_id, sandbox)
                flows_checked += 1

                agg_failed_runs += metrics.failed_runs
                agg_total_runs += metrics.total_runs
                agg_failed_records += metrics.failed_records
                agg_total_records += metrics.total_records

                for err in metrics.top_errors:
                    t = err.get("type", "UNKNOWN")
                    error_type_agg[t] = error_type_agg.get(t, 0) + err.get("count", 0)

                self._check_error_rate(flow_id, metrics.error_rate, anomalies)
                self._check_run_failure_rate(flow_id, metrics.failed_runs, metrics.total_runs, anomalies)

                vol_anomaly = self._check_volume_anomaly(flow_id, metrics.total_records)
                if vol_anomaly:
                    anomalies.append(vol_anomaly)

            except Exception as e:
                logger.warning("ingestion_monitor.flow_failed", flow_id=flow_id, error=str(e))

        aggregate_error_rate = (
            agg_failed_records / agg_total_records if agg_total_records > 0 else 0.0
        )
        top_errors = sorted(
            [{"type": k, "count": v} for k, v in error_type_agg.items()],
            key=lambda x: x["count"],
            reverse=True,
        )[:10]

        # Health score: start at 100, deduct per anomaly
        score = 100.0
        for a in anomalies:
            score -= 25.0 if a.severity == "critical" else 10.0
        score = max(0.0, score)

        return IngestionHealthReport(
            sandbox=sandbox,
            scanned_at=datetime.now(timezone.utc),
            dataflows_checked=flows_checked,
            anomalies=anomalies,
            aggregate_error_rate=aggregate_error_rate,
            failed_runs=agg_failed_runs,
            total_runs=agg_total_runs,
            health_score=score,
            top_error_types=top_errors,
        )

    # ── Detection helpers ──────────────────────────────────────────────

    def _check_error_rate(
        self,
        flow_id: str,
        error_rate: float,
        anomalies: list[IngestionAnomaly],
    ) -> None:
        if error_rate >= _CRITICAL_ERROR_RATE:
            anomalies.append(IngestionAnomaly(
                anomaly_type="high_error_rate",
                severity="critical",
                flow_id=flow_id,
                description=(
                    f"Record error rate {error_rate:.1%} exceeds critical threshold "
                    f"{_CRITICAL_ERROR_RATE:.1%}"
                ),
                metric_value=error_rate,
                threshold=_CRITICAL_ERROR_RATE,
            ))
        elif error_rate >= _WARNING_ERROR_RATE:
            anomalies.append(IngestionAnomaly(
                anomaly_type="high_error_rate",
                severity="warning",
                flow_id=flow_id,
                description=(
                    f"Record error rate {error_rate:.1%} exceeds warning threshold "
                    f"{_WARNING_ERROR_RATE:.1%}"
                ),
                metric_value=error_rate,
                threshold=_WARNING_ERROR_RATE,
            ))

    def _check_run_failure_rate(
        self,
        flow_id: str,
        failed: int,
        total: int,
        anomalies: list[IngestionAnomaly],
    ) -> None:
        if total == 0:
            return
        rate = failed / total
        if rate >= _CRITICAL_FAILURE_RATE:
            anomalies.append(IngestionAnomaly(
                anomaly_type="high_run_failure_rate",
                severity="critical",
                flow_id=flow_id,
                description=f"{failed}/{total} runs failed ({rate:.1%} ≥ {_CRITICAL_FAILURE_RATE:.1%})",
                metric_value=rate,
                threshold=_CRITICAL_FAILURE_RATE,
            ))
        elif rate >= _WARNING_FAILURE_RATE:
            anomalies.append(IngestionAnomaly(
                anomaly_type="high_run_failure_rate",
                severity="warning",
                flow_id=flow_id,
                description=f"{failed}/{total} runs failed ({rate:.1%} ≥ {_WARNING_FAILURE_RATE:.1%})",
                metric_value=rate,
                threshold=_WARNING_FAILURE_RATE,
            ))

    def _check_volume_anomaly(
        self,
        flow_id: str,
        current_volume: int,
    ) -> IngestionAnomaly | None:
        """
        Flag unusual volume anomalies using Isolation Forest when trained,
        falling back to rolling z-score during cold start (< 20 observations).
        """
        history = self._volume_history.setdefault(flow_id, [])
        detector = self._detectors.setdefault(flow_id, VolumeAnomalyDetector())

        # Retrain whenever history grows past a new 20-sample boundary
        if len(history) > 0 and len(history) % 20 == 0:
            detector.train([float(v) for v in history])

        result: IngestionAnomaly | None = None

        if detector.is_ready:
            # Isolation Forest path
            if detector.predict(float(current_volume)):
                mean = statistics.mean(history) if history else 0.0
                result = IngestionAnomaly(
                    anomaly_type="volume_drop",
                    severity="warning",
                    flow_id=flow_id,
                    description=(
                        f"Ingestion volume {current_volume:,} flagged as anomalous "
                        f"by Isolation Forest (rolling mean: {mean:,.0f})"
                    ),
                    metric_value=float(current_volume),
                    threshold=mean,
                )
        elif len(history) >= 5:
            # Z-score cold-start fallback
            mean = statistics.mean(history)
            stdev = statistics.stdev(history) if len(history) > 1 else 0.0
            threshold = mean - _VOLUME_DROP_SIGMA * stdev
            if stdev > 0 and current_volume < threshold:
                result = IngestionAnomaly(
                    anomaly_type="volume_drop",
                    severity="warning",
                    flow_id=flow_id,
                    description=(
                        f"Ingestion volume {current_volume:,} dropped >{_VOLUME_DROP_SIGMA}σ "
                        f"below rolling mean {mean:,.0f}"
                    ),
                    metric_value=float(current_volume),
                    threshold=threshold,
                )

        history.append(current_volume)
        self._volume_history[flow_id] = history[-100:]
        return result

    def _empty_report(self, sandbox: str) -> IngestionHealthReport:
        return IngestionHealthReport(
            sandbox=sandbox,
            scanned_at=datetime.now(timezone.utc),
            dataflows_checked=0,
            anomalies=[],
            aggregate_error_rate=0.0,
            failed_runs=0,
            total_runs=0,
            health_score=100.0,
            top_error_types=[],
        )


# Module-level singleton
ingestion_monitor = IngestionMonitor()
