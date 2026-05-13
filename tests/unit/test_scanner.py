"""Unit tests for GovernanceScanner and SandboxScanner."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from datasentinel.core.scanner import GovernanceScanner, SandboxScanner
from datasentinel.core.health_scorer import HealthScore
from datasentinel.core.identity_analyzer import GraphHealthReport
from datasentinel.core.ingestion_monitor import IngestionHealthReport
from datasentinel.core.schema_drift import DriftReport


def _empty_drift_report() -> DriftReport:
    return DriftReport(
        scan_id="s1",
        sandbox="test",
        scanned_at=datetime.now(timezone.utc),
        schemas_scanned=0,
        changes=[],
    )


def _empty_identity_report() -> GraphHealthReport:
    return GraphHealthReport(
        sandbox="test",
        scanned_at=datetime.now(timezone.utc),
        namespaces_checked=0,
        total_clusters_sampled=0,
        anomalies=[],
        avg_cluster_size=0.0,
        max_cluster_size=0,
        health_score=100.0,
    )


def _empty_ingestion_report() -> IngestionHealthReport:
    return IngestionHealthReport(
        sandbox="test",
        scanned_at=datetime.now(timezone.utc),
        dataflows_checked=0,
        anomalies=[],
        aggregate_error_rate=0.0,
        failed_runs=0,
        total_runs=0,
        health_score=100.0,
        top_error_types=[],
    )


class TestSandboxScanner:
    @pytest.mark.asyncio
    async def test_run_schema_scan_stores_report(self):
        scanner = SandboxScanner("test")

        with patch("datasentinel.core.scanner.drift_detector") as mock_drift, \
             patch("datasentinel.core.scanner.db") as mock_db, \
             patch("datasentinel.core.scanner.cache") as mock_cache:
            mock_drift.run_scan = AsyncMock(return_value=_empty_drift_report())
            mock_db.save_scan_report = AsyncMock()
            mock_cache.set_schema_snapshot = AsyncMock()

            report = await scanner.run_schema_scan()

            assert scanner.last_drift_report is report
            assert "schema" in scanner.last_scan_at
            mock_db.save_scan_report.assert_called_once_with(report)

    @pytest.mark.asyncio
    async def test_run_identity_scan_stores_report(self):
        scanner = SandboxScanner("test")

        with patch("datasentinel.core.scanner.identity_analyzer") as mock_ia:
            mock_ia.analyze = AsyncMock(return_value=_empty_identity_report())
            report = await scanner.run_identity_scan()

            assert scanner.last_identity_report is report
            assert "identity" in scanner.last_scan_at

    @pytest.mark.asyncio
    async def test_run_ingestion_scan_stores_report(self):
        scanner = SandboxScanner("test")

        with patch("datasentinel.core.scanner.ingestion_monitor") as mock_im:
            mock_im.analyze = AsyncMock(return_value=_empty_ingestion_report())
            report = await scanner.run_ingestion_scan()

            assert scanner.last_ingestion_report is report
            assert "ingestion" in scanner.last_scan_at

    @pytest.mark.asyncio
    async def test_compute_health_uses_all_reports(self):
        scanner = SandboxScanner("test")
        scanner.last_drift_report = _empty_drift_report()
        scanner.last_identity_report = _empty_identity_report()
        scanner.last_ingestion_report = _empty_ingestion_report()

        with patch("datasentinel.core.scanner.health_scorer") as mock_hs, \
             patch("datasentinel.core.scanner.db") as mock_db, \
             patch("datasentinel.core.scanner.cache") as mock_cache, \
             patch("datasentinel.core.scanner.event_bus") as mock_eb, \
             patch("datasentinel.core.scanner.alert_router") as mock_ar:
            fake_score = HealthScore(
                sandbox="test",
                overall_score=100.0,
                schema_score=100.0,
                identity_score=100.0,
                ingestion_score=100.0,
                computed_at=datetime.now(timezone.utc),
                components={},
            )
            mock_hs.compute = MagicMock(return_value=fake_score)
            mock_db.save_health_score = AsyncMock()
            mock_cache.set_health_score = AsyncMock()
            mock_eb.publish = AsyncMock()
            mock_ar.route_health_score = AsyncMock()

            score = await scanner.compute_and_persist_health()

            assert score is fake_score
            call_kwargs = mock_hs.compute.call_args.kwargs
            assert call_kwargs["drift_report"] is scanner.last_drift_report
            assert call_kwargs["identity_report"] is scanner.last_identity_report
            assert call_kwargs["ingestion_report"] is scanner.last_ingestion_report

    def test_to_status_dict_before_any_scan(self):
        scanner = SandboxScanner("test")
        status = scanner.to_status_dict()
        assert status["sandbox"] == "test"
        assert status["health_score"] is None
        assert status["grade"] is None


class TestGovernanceScanner:
    @pytest.mark.asyncio
    async def test_start_creates_tasks_per_sandbox(self):
        gs = GovernanceScanner()

        with patch.object(gs, "_schema_loop", new=AsyncMock()), \
             patch.object(gs, "_identity_loop", new=AsyncMock()), \
             patch.object(gs, "_ingestion_loop", new=AsyncMock()), \
             patch("datasentinel.core.scanner.drift_detector") as mock_drift:
            mock_drift.load_rules = MagicMock()
            await gs.start(["sandbox-a", "sandbox-b"])
            assert len(gs._tasks) == 6
            assert gs._running

    @pytest.mark.asyncio
    async def test_start_is_idempotent(self):
        gs = GovernanceScanner()
        gs._running = True

        with patch("datasentinel.core.scanner.drift_detector"):
            await gs.start(["test"])
            assert len(gs._tasks) == 0

    @pytest.mark.asyncio
    async def test_stop_cancels_tasks(self):
        gs = GovernanceScanner()
        gs._running = True

        # Add a real long-running task to cancel
        async def long_task():
            await asyncio.sleep(9999)

        task = asyncio.create_task(long_task())
        gs._tasks.append(task)

        await gs.stop()

        assert not gs._running
        assert len(gs._tasks) == 0
        assert task.cancelled()

    def test_get_scanner_creates_if_missing(self):
        gs = GovernanceScanner()
        scanner = gs.get_scanner("my-sandbox")
        assert scanner.sandbox == "my-sandbox"
        assert gs.get_scanner("my-sandbox") is scanner  # same instance

    def test_all_status_returns_list(self):
        gs = GovernanceScanner()
        gs.get_scanner("a")
        gs.get_scanner("b")
        statuses = gs.all_status()
        assert len(statuses) == 2
        assert {s["sandbox"] for s in statuses} == {"a", "b"}
