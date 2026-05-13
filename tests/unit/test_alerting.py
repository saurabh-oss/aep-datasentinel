"""Unit tests for the AlertRouter."""

from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

import pytest

from datasentinel.core.alerting import AlertRouter, HEALTH_ALERT_THRESHOLD
from datasentinel.core.health_scorer import HealthScore
from datasentinel.core.identity_analyzer import GraphAnomaly, GraphHealthReport
from datasentinel.core.ingestion_monitor import IngestionAnomaly, IngestionHealthReport
from datasentinel.core.schema_drift import SchemaChange, DriftReport, Severity


# ── Helpers ────────────────────────────────────────────────────────────

def _make_health_score(overall: float = 90.0) -> HealthScore:
    return HealthScore(
        sandbox="test",
        overall_score=overall,
        schema_score=overall,
        identity_score=overall,
        ingestion_score=overall,
        computed_at=datetime.now(timezone.utc),
        components={},
    )


def _make_drift_report(critical: int = 0, warning: int = 0) -> DriftReport:
    changes = []
    from datasentinel.core.schema_drift import ChangeType
    for _ in range(critical):
        changes.append(SchemaChange(
            severity=Severity.CRITICAL,
            schema_id="https://example.com/schema",
            schema_title="Test Schema",
            field_path="field.name",
            change_type=ChangeType.FIELD_TYPE_CHANGED,
            description="Field type changed",
            old_value="string",
            new_value="integer",
        ))
    for _ in range(warning):
        changes.append(SchemaChange(
            severity=Severity.WARNING,
            schema_id="https://example.com/schema",
            schema_title="Test Schema",
            field_path="field.label",
            change_type=ChangeType.DESCRIPTION_CHANGED,
            description="Label changed",
            old_value="Old",
            new_value="New",
        ))
    return DriftReport(
        scan_id="test-scan",
        sandbox="test",
        scanned_at=datetime.now(timezone.utc),
        schemas_scanned=1,
        changes=changes,
    )


def _make_identity_report(critical_anomalies: int = 0, warning_anomalies: int = 0) -> GraphHealthReport:
    anomalies = []
    for _ in range(critical_anomalies):
        anomalies.append(GraphAnomaly(
            anomaly_type="oversized_cluster",
            severity="critical",
            namespace="ECID",
            description="Cluster too large",
            metric_value=200.0,
            threshold=100.0,
        ))
    for _ in range(warning_anomalies):
        anomalies.append(GraphAnomaly(
            anomaly_type="merge_velocity_spike",
            severity="warning",
            namespace="all",
            description="Velocity spike",
            metric_value=50.0,
            threshold=30.0,
        ))
    score = 100.0 - 25.0 * critical_anomalies - 10.0 * warning_anomalies
    return GraphHealthReport(
        sandbox="test",
        scanned_at=datetime.now(timezone.utc),
        namespaces_checked=2,
        total_clusters_sampled=10,
        anomalies=anomalies,
        avg_cluster_size=5.0,
        max_cluster_size=200 if critical_anomalies else 10,
        health_score=max(0.0, score),
    )


def _make_ingestion_report(critical: int = 0, warning: int = 0) -> IngestionHealthReport:
    anomalies = []
    for _ in range(critical):
        anomalies.append(IngestionAnomaly(
            anomaly_type="high_error_rate",
            severity="critical",
            flow_id="flow-1",
            description="High error rate",
            metric_value=0.06,
            threshold=0.05,
        ))
    for _ in range(warning):
        anomalies.append(IngestionAnomaly(
            anomaly_type="volume_drop",
            severity="warning",
            flow_id="flow-2",
            description="Volume dropped",
            metric_value=100.0,
            threshold=500.0,
        ))
    score = 100.0 - 25.0 * critical - 10.0 * warning
    return IngestionHealthReport(
        sandbox="test",
        scanned_at=datetime.now(timezone.utc),
        dataflows_checked=2,
        anomalies=anomalies,
        aggregate_error_rate=0.06 if critical else 0.0,
        failed_runs=critical * 3,
        total_runs=10,
        health_score=max(0.0, score),
        top_error_types=[],
    )


# ── AlertRouter tests ──────────────────────────────────────────────────


class TestAlertRouter:
    @pytest.mark.asyncio
    async def test_schema_drift_clean_resolves_pagerduty(self):
        router = AlertRouter()
        with patch("datasentinel.core.alerting.pagerduty_notifier") as mock_pd, \
             patch("datasentinel.core.alerting.slack_notifier") as mock_slack:
            mock_pd.resolve_schema_drift = AsyncMock()
            mock_slack.send_schema_drift_alert = AsyncMock()

            await router.route_schema_drift("test", _make_drift_report(), _make_health_score())

            mock_pd.resolve_schema_drift.assert_called_once_with("test")
            mock_slack.send_schema_drift_alert.assert_not_called()

    @pytest.mark.asyncio
    async def test_schema_drift_critical_triggers_pagerduty_and_slack(self):
        router = AlertRouter()
        with patch("datasentinel.core.alerting.pagerduty_notifier") as mock_pd, \
             patch("datasentinel.core.alerting.slack_notifier") as mock_slack:
            mock_pd.trigger_schema_drift = AsyncMock()
            mock_pd.resolve_schema_drift = AsyncMock()
            mock_slack.send_schema_drift_alert = AsyncMock()

            await router.route_schema_drift(
                "test", _make_drift_report(critical=2), _make_health_score(55.0)
            )

            mock_slack.send_schema_drift_alert.assert_called_once()
            mock_pd.trigger_schema_drift.assert_called_once()

    @pytest.mark.asyncio
    async def test_schema_drift_warning_only_resolves_pagerduty(self):
        router = AlertRouter()
        with patch("datasentinel.core.alerting.pagerduty_notifier") as mock_pd, \
             patch("datasentinel.core.alerting.slack_notifier") as mock_slack:
            mock_pd.resolve_schema_drift = AsyncMock()
            mock_slack.send_schema_drift_alert = AsyncMock()

            await router.route_schema_drift(
                "test", _make_drift_report(warning=3), _make_health_score(80.0)
            )

            mock_slack.send_schema_drift_alert.assert_called_once()
            mock_pd.resolve_schema_drift.assert_called_once()

    @pytest.mark.asyncio
    async def test_identity_critical_triggers_pagerduty(self):
        router = AlertRouter()
        with patch("datasentinel.core.alerting.pagerduty_notifier") as mock_pd, \
             patch("datasentinel.core.alerting.slack_notifier") as mock_slack:
            mock_pd.trigger_identity_anomaly = AsyncMock()
            mock_slack.send_identity_anomaly_alert = AsyncMock()

            await router.route_identity(
                "test", _make_identity_report(critical_anomalies=1), _make_health_score(75.0)
            )

            mock_slack.send_identity_anomaly_alert.assert_called_once()
            mock_pd.trigger_identity_anomaly.assert_called_once()

    @pytest.mark.asyncio
    async def test_identity_clean_resolves_pagerduty(self):
        router = AlertRouter()
        with patch("datasentinel.core.alerting.pagerduty_notifier") as mock_pd, \
             patch("datasentinel.core.alerting.slack_notifier") as mock_slack:
            mock_pd.resolve_identity_anomaly = AsyncMock()
            mock_slack.send_identity_anomaly_alert = AsyncMock()

            await router.route_identity(
                "test", _make_identity_report(), _make_health_score()
            )

            mock_pd.resolve_identity_anomaly.assert_called_once_with("test")
            mock_slack.send_identity_anomaly_alert.assert_not_called()

    @pytest.mark.asyncio
    async def test_ingestion_critical_triggers_pagerduty(self):
        router = AlertRouter()
        with patch("datasentinel.core.alerting.pagerduty_notifier") as mock_pd, \
             patch("datasentinel.core.alerting.slack_notifier") as mock_slack:
            mock_pd.trigger_ingestion_degradation = AsyncMock()
            mock_slack.send_ingestion_anomaly_alert = AsyncMock()

            await router.route_ingestion(
                "test", _make_ingestion_report(critical=1), _make_health_score(60.0)
            )

            mock_slack.send_ingestion_anomaly_alert.assert_called_once()
            mock_pd.trigger_ingestion_degradation.assert_called_once()

    @pytest.mark.asyncio
    async def test_health_score_alert_fires_below_threshold(self):
        router = AlertRouter()
        with patch("datasentinel.core.alerting.slack_notifier") as mock_slack:
            mock_slack.send_health_score_alert = AsyncMock()

            score = _make_health_score(overall=HEALTH_ALERT_THRESHOLD - 1)
            await router.route_health_score("test", score, previous_score=80.0)

            mock_slack.send_health_score_alert.assert_called_once()

    @pytest.mark.asyncio
    async def test_health_score_alert_suppressed_above_threshold(self):
        router = AlertRouter()
        with patch("datasentinel.core.alerting.slack_notifier") as mock_slack:
            mock_slack.send_health_score_alert = AsyncMock()

            score = _make_health_score(overall=HEALTH_ALERT_THRESHOLD + 1)
            await router.route_health_score("test", score)

            mock_slack.send_health_score_alert.assert_not_called()
