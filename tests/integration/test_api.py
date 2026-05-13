"""
Integration tests for the DataSentinel REST API.

Tests run against the actual FastAPI app (ASGI transport) with no live AEP
or database connections required — storage layer methods are no-ops when
their respective services are unavailable.

Run with: pytest tests/integration/ -v
"""

from __future__ import annotations

import pytest
from httpx import ASGITransport, AsyncClient

from datasentinel.api.routes import app


@pytest.fixture
async def client():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


class TestOpsEndpoints:
    async def test_liveness(self, client: AsyncClient) -> None:
        response = await client.get("/healthz")
        assert response.status_code == 200
        assert response.json() == {"status": "ok"}

    async def test_readiness(self, client: AsyncClient) -> None:
        response = await client.get("/readyz")
        assert response.status_code == 200
        assert response.json()["status"] == "ready"

    async def test_metrics_returns_prometheus_format(self, client: AsyncClient) -> None:
        response = await client.get("/metrics")
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/plain")


class TestGovernanceEndpoints:
    async def test_list_issues_404_when_no_scan(self, client: AsyncClient) -> None:
        response = await client.get("/api/v1/issues/no-such-sandbox")
        assert response.status_code == 404

    async def test_health_score_returns_valid_shape(self, client: AsyncClient) -> None:
        response = await client.get("/api/v1/health/test-sandbox")
        assert response.status_code == 200
        data = response.json()
        assert "overall_score" in data
        assert "grade" in data
        assert data["grade"] in {"A", "B", "C", "D", "F"}
        assert 0 <= data["overall_score"] <= 100

    async def test_health_score_no_scan_returns_100(self, client: AsyncClient) -> None:
        """Without a prior scan, all pillar scores default to 100."""
        response = await client.get("/api/v1/health/fresh-sandbox")
        assert response.status_code == 200
        assert response.json()["overall_score"] == pytest.approx(100.0)

    async def test_list_issues_severity_filter(self, client: AsyncClient) -> None:
        response = await client.get("/api/v1/issues/missing?severity=critical")
        assert response.status_code == 404

    async def test_health_history_no_db(self, client: AsyncClient) -> None:
        """History endpoint returns empty list when DB is unavailable."""
        response = await client.get("/api/v1/health/test-sandbox/history")
        assert response.status_code == 200
        data = response.json()
        assert "history" in data
        assert isinstance(data["history"], list)
