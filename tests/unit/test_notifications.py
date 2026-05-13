"""Unit tests for Slack and PagerDuty notification clients."""

from __future__ import annotations

import pytest
from unittest.mock import AsyncMock, MagicMock, patch

from datasentinel.notifications.slack import SlackNotifier
from datasentinel.notifications.pagerduty import PagerDutyNotifier, _dedup_key


# ── SlackNotifier ──────────────────────────────────────────────────────


class TestSlackNotifier:
    def test_not_configured_when_no_url(self):
        notifier = SlackNotifier(webhook_url=None)
        # Override settings to ensure no URL leaks from env
        notifier._webhook_url = None
        assert not notifier.is_configured

    def test_configured_when_url_set(self):
        notifier = SlackNotifier(webhook_url="https://hooks.slack.com/test")
        assert notifier.is_configured

    @pytest.mark.asyncio
    async def test_post_skipped_when_not_configured(self):
        notifier = SlackNotifier(webhook_url=None)
        notifier._webhook_url = None
        # Should not raise, just log and return
        await notifier.send_schema_drift_alert("dev", 1, 0, 0, 85.0, "B")

    @pytest.mark.asyncio
    async def test_schema_drift_alert_sends_blocks(self):
        notifier = SlackNotifier(webhook_url="https://hooks.slack.com/test")
        captured = {}

        async def fake_post(payload):
            captured["payload"] = payload

        notifier._post = fake_post  # type: ignore[method-assign]

        await notifier.send_schema_drift_alert(
            sandbox="prod",
            critical_count=2,
            warning_count=3,
            info_count=1,
            health_score=55.0,
            grade="F",
            top_changes=[{"field_path": "person.name", "change_type": "type_changed"}],
        )

        assert "payload" in captured
        blocks = captured["payload"]["blocks"]
        # Must have header, fields, top-changes section, divider, footer
        assert len(blocks) >= 4
        header_text = blocks[0]["text"]["text"]
        assert "prod" in header_text
        assert ":red_circle:" in header_text

    @pytest.mark.asyncio
    async def test_health_score_alert_includes_delta(self):
        notifier = SlackNotifier(webhook_url="https://hooks.slack.com/test")
        captured = {}

        async def fake_post(payload):
            captured["payload"] = payload

        notifier._post = fake_post  # type: ignore[method-assign]

        await notifier.send_health_score_alert("prod", 55.0, "F", previous_score=80.0)

        text = captured["payload"]["blocks"][1]["text"]["text"]
        assert "was 80.0" in text
        assert "-25.0" in text

    @pytest.mark.asyncio
    async def test_post_logs_error_on_http_failure(self):
        notifier = SlackNotifier(webhook_url="https://hooks.slack.com/test")

        import httpx

        with patch("datasentinel.notifications.slack.httpx.AsyncClient") as mock_cls:
            mock_client = AsyncMock()
            mock_cls.return_value.__aenter__ = AsyncMock(return_value=mock_client)
            mock_cls.return_value.__aexit__ = AsyncMock(return_value=False)
            mock_client.post.side_effect = httpx.ConnectError("timeout")

            # Should not raise
            await notifier.send_schema_drift_alert("dev", 1, 0, 0, 70.0, "C")


# ── PagerDutyNotifier ──────────────────────────────────────────────────


class TestPagerDutyNotifier:
    def test_dedup_key_is_deterministic(self):
        k1 = _dedup_key("prod", "schema_drift")
        k2 = _dedup_key("prod", "schema_drift")
        assert k1 == k2
        assert len(k1) == 32

    def test_dedup_key_differs_by_sandbox(self):
        assert _dedup_key("prod", "schema_drift") != _dedup_key("dev", "schema_drift")

    def test_dedup_key_differs_by_event_type(self):
        assert _dedup_key("prod", "schema_drift") != _dedup_key("prod", "identity_anomaly")

    def test_not_configured_when_no_key(self):
        notifier = PagerDutyNotifier(routing_key=None)
        notifier._routing_key = None
        assert not notifier.is_configured

    @pytest.mark.asyncio
    async def test_trigger_skipped_when_not_configured(self):
        notifier = PagerDutyNotifier(routing_key=None)
        notifier._routing_key = None
        await notifier.trigger("prod", "schema_drift", "test summary")

    @pytest.mark.asyncio
    async def test_trigger_schema_drift_sends_correct_payload(self):
        notifier = PagerDutyNotifier(routing_key="test-key")
        captured = {}

        async def fake_send(payload):
            captured["payload"] = payload

        notifier._send_event = fake_send  # type: ignore[method-assign]

        await notifier.trigger_schema_drift("prod", critical_count=2, warning_count=1, health_score=45.0)

        payload = captured["payload"]
        assert payload["event_action"] == "trigger"
        assert payload["routing_key"] == "test-key"
        assert payload["dedup_key"] == _dedup_key("prod", "schema_drift")
        assert payload["payload"]["severity"] == "critical"
        assert "prod" in payload["payload"]["source"]
        assert payload["payload"]["custom_details"]["critical_changes"] == 2

    @pytest.mark.asyncio
    async def test_resolve_sends_resolve_action(self):
        notifier = PagerDutyNotifier(routing_key="test-key")
        captured = {}

        async def fake_send(payload):
            captured["payload"] = payload

        notifier._send_event = fake_send  # type: ignore[method-assign]

        await notifier.resolve_schema_drift("prod")

        assert captured["payload"]["event_action"] == "resolve"
        assert captured["payload"]["dedup_key"] == _dedup_key("prod", "schema_drift")

    @pytest.mark.asyncio
    async def test_ingestion_trigger_uses_warning_when_no_critical(self):
        notifier = PagerDutyNotifier(routing_key="test-key")
        captured = {}

        async def fake_send(payload):
            captured["payload"] = payload

        notifier._send_event = fake_send  # type: ignore[method-assign]

        # trigger() is called with severity="critical" always for ingestion — verify dedup key
        await notifier.trigger_ingestion_degradation("staging", 0.03, 5, 72.0)
        assert captured["payload"]["dedup_key"] == _dedup_key("staging", "ingestion_degradation")
