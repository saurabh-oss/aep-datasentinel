"""
Alert router — evaluates governance scan results and dispatches notifications.

Routing rules:
  Schema drift:    Slack always; PagerDuty when critical_count > 0
  Identity:        Slack always; PagerDuty when any critical anomaly
  Ingestion:       Slack always; PagerDuty when any critical anomaly
  Health score:    Slack when overall_score < HEALTH_ALERT_THRESHOLD

Auto-resolve: PagerDuty incidents are resolved when a clean scan is detected
(no anomalies / no critical changes) to keep alert noise low.
"""

from __future__ import annotations

import structlog

from datasentinel.core.health_scorer import HealthScore
from datasentinel.core.identity_analyzer import GraphHealthReport
from datasentinel.core.ingestion_monitor import IngestionHealthReport
from datasentinel.core.schema_drift import DriftReport
from datasentinel.notifications.pagerduty import pagerduty_notifier
from datasentinel.notifications.slack import slack_notifier

logger = structlog.get_logger(__name__)

# Overall health score below this triggers a Slack alert
HEALTH_ALERT_THRESHOLD = 70.0


class AlertRouter:
    """
    Central alert dispatcher.

    Call route_* after each pillar scan completes. Pass the previous health
    score for delta-aware health score alerts.
    """

    async def route_schema_drift(
        self,
        sandbox: str,
        drift_report: DriftReport,
        health_score: HealthScore,
    ) -> None:
        critical = drift_report.critical_count
        warning = drift_report.warning_count
        info = drift_report.info_count
        total = critical + warning + info

        if total == 0:
            await pagerduty_notifier.resolve_schema_drift(sandbox)
            logger.info("alerting.schema_drift.clean", sandbox=sandbox)
            return

        logger.info(
            "alerting.schema_drift.routing",
            sandbox=sandbox,
            critical=critical,
            warning=warning,
        )

        top_changes = [
            {
                "field_path": c.field_path,
                "change_type": c.change_type,
            }
            for c in drift_report.changes[:5]
        ]

        await slack_notifier.send_schema_drift_alert(
            sandbox=sandbox,
            critical_count=critical,
            warning_count=warning,
            info_count=info,
            health_score=health_score.schema_score,
            grade=health_score.grade,
            top_changes=top_changes,
        )

        if critical > 0:
            await pagerduty_notifier.trigger_schema_drift(
                sandbox=sandbox,
                critical_count=critical,
                warning_count=warning,
                health_score=health_score.schema_score,
            )
        else:
            # No critical changes — resolve any lingering PD incident
            await pagerduty_notifier.resolve_schema_drift(sandbox)

    async def route_identity(
        self,
        sandbox: str,
        identity_report: GraphHealthReport,
        health_score: HealthScore,
    ) -> None:
        if not identity_report.anomalies:
            await pagerduty_notifier.resolve_identity_anomaly(sandbox)
            logger.info("alerting.identity.clean", sandbox=sandbox)
            return

        anomaly_dicts = [
            {
                "type": a.anomaly_type,
                "severity": a.severity,
                "description": a.description,
            }
            for a in identity_report.anomalies
        ]
        has_critical = any(a.severity == "critical" for a in identity_report.anomalies)

        logger.info(
            "alerting.identity.routing",
            sandbox=sandbox,
            anomalies=len(identity_report.anomalies),
            has_critical=has_critical,
        )

        await slack_notifier.send_identity_anomaly_alert(
            sandbox=sandbox,
            anomaly_count=len(identity_report.anomalies),
            health_score=health_score.identity_score,
            grade=health_score.grade,
            anomalies=anomaly_dicts,
        )

        if has_critical:
            await pagerduty_notifier.trigger_identity_anomaly(
                sandbox=sandbox,
                anomaly_count=len(identity_report.anomalies),
                health_score=health_score.identity_score,
            )
        else:
            await pagerduty_notifier.resolve_identity_anomaly(sandbox)

    async def route_ingestion(
        self,
        sandbox: str,
        ingestion_report: IngestionHealthReport,
        health_score: HealthScore,
    ) -> None:
        if not ingestion_report.anomalies:
            await pagerduty_notifier.resolve_ingestion_degradation(sandbox)
            logger.info("alerting.ingestion.clean", sandbox=sandbox)
            return

        anomaly_dicts = [
            {
                "type": a.anomaly_type,
                "severity": a.severity,
                "flow_id": a.flow_id,
                "description": a.description,
            }
            for a in ingestion_report.anomalies
        ]
        has_critical = any(a.severity == "critical" for a in ingestion_report.anomalies)

        logger.info(
            "alerting.ingestion.routing",
            sandbox=sandbox,
            anomalies=len(ingestion_report.anomalies),
            has_critical=has_critical,
        )

        await slack_notifier.send_ingestion_anomaly_alert(
            sandbox=sandbox,
            error_rate=ingestion_report.aggregate_error_rate,
            failed_runs=ingestion_report.failed_runs,
            total_runs=ingestion_report.total_runs,
            health_score=health_score.ingestion_score,
            grade=health_score.grade,
            anomalies=anomaly_dicts,
        )

        if has_critical:
            await pagerduty_notifier.trigger_ingestion_degradation(
                sandbox=sandbox,
                error_rate=ingestion_report.aggregate_error_rate,
                failed_runs=ingestion_report.failed_runs,
                health_score=health_score.ingestion_score,
            )
        else:
            await pagerduty_notifier.resolve_ingestion_degradation(sandbox)

    async def route_health_score(
        self,
        sandbox: str,
        health_score: HealthScore,
        previous_score: float | None = None,
    ) -> None:
        """Fire a summary alert when the composite score drops below threshold."""
        if health_score.overall_score < HEALTH_ALERT_THRESHOLD:
            logger.info(
                "alerting.health_score.alert",
                sandbox=sandbox,
                score=health_score.overall_score,
                grade=health_score.grade,
            )
            await slack_notifier.send_health_score_alert(
                sandbox=sandbox,
                overall_score=health_score.overall_score,
                grade=health_score.grade,
                previous_score=previous_score,
            )


# Module-level singleton
alert_router = AlertRouter()
