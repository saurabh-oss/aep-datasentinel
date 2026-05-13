"""
Slack notification client using Block Kit webhooks.

Formats schema drift, identity, and ingestion anomaly events as rich
Slack messages using Block Kit blocks. Requires SLACK_WEBHOOK_URL in config.
"""

from __future__ import annotations

from typing import Any

import httpx
import structlog

from datasentinel.config import settings

logger = structlog.get_logger(__name__)

# Severity → emoji mapping
_SEVERITY_EMOJI = {
    "critical": ":red_circle:",
    "warning": ":large_yellow_circle:",
    "info": ":large_blue_circle:",
}
_GRADE_EMOJI = {"A": ":white_check_mark:", "B": ":large_green_circle:", "C": ":large_yellow_circle:", "D": ":orange_circle:", "F": ":red_circle:"}


def _header_block(text: str) -> dict[str, Any]:
    return {"type": "header", "text": {"type": "plain_text", "text": text, "emoji": True}}


def _section_block(text: str) -> dict[str, Any]:
    return {"type": "section", "text": {"type": "mrkdwn", "text": text}}


def _fields_block(fields: list[str]) -> dict[str, Any]:
    return {
        "type": "section",
        "fields": [{"type": "mrkdwn", "text": f} for f in fields],
    }


def _divider() -> dict[str, Any]:
    return {"type": "divider"}


class SlackNotifier:
    """
    Sends formatted governance alerts to a Slack channel via incoming webhook.

    All methods are fire-and-forget (log on failure, don't raise). This prevents
    notification failures from interrupting the scan pipeline.
    """

    def __init__(self, webhook_url: str | None = None) -> None:
        self._webhook_url = webhook_url or settings.notifications.slack_webhook_url

    @property
    def is_configured(self) -> bool:
        return bool(self._webhook_url)

    async def _post(self, payload: dict[str, Any]) -> None:
        if not self._webhook_url:
            logger.debug("slack.not_configured")
            return
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                resp = await client.post(self._webhook_url, json=payload)
                resp.raise_for_status()
                logger.info("slack.sent", status=resp.status_code)
        except Exception as e:
            logger.error("slack.send_failed", error=str(e))

    async def send_schema_drift_alert(
        self,
        sandbox: str,
        critical_count: int,
        warning_count: int,
        info_count: int,
        health_score: float,
        grade: str,
        top_changes: list[dict[str, Any]] | None = None,
    ) -> None:
        severity = "critical" if critical_count > 0 else "warning" if warning_count > 0 else "info"
        emoji = _SEVERITY_EMOJI.get(severity, ":large_blue_circle:")
        grade_emoji = _GRADE_EMOJI.get(grade, "")

        blocks: list[dict[str, Any]] = [
            _header_block(f"{emoji} Schema Drift Detected — {sandbox}"),
            _fields_block([
                f"*Critical changes:* {critical_count}",
                f"*Warning changes:* {warning_count}",
                f"*Info changes:* {info_count}",
                f"*Health score:* {health_score:.1f}/100 {grade_emoji} ({grade})",
            ]),
        ]

        if top_changes:
            lines = [f"• `{c.get('field_path', '?')}` — {c.get('change_type', '?')}" for c in top_changes[:5]]
            blocks.append(_section_block("*Top affected fields:*\n" + "\n".join(lines)))

        blocks.append(_divider())
        blocks.append(_section_block(f"_DataSentinel · Sandbox: `{sandbox}`_"))

        await self._post({"blocks": blocks})

    async def send_identity_anomaly_alert(
        self,
        sandbox: str,
        anomaly_count: int,
        health_score: float,
        grade: str,
        anomalies: list[dict[str, Any]] | None = None,
    ) -> None:
        emoji = _SEVERITY_EMOJI["critical"] if any(
            a.get("severity") == "critical" for a in (anomalies or [])
        ) else _SEVERITY_EMOJI["warning"]

        blocks: list[dict[str, Any]] = [
            _header_block(f"{emoji} Identity Graph Anomalies — {sandbox}"),
            _fields_block([
                f"*Anomalies detected:* {anomaly_count}",
                f"*Health score:* {health_score:.1f}/100 {_GRADE_EMOJI.get(grade, '')} ({grade})",
            ]),
        ]

        if anomalies:
            lines = [
                f"• {_SEVERITY_EMOJI.get(a.get('severity','info'), '')} `{a.get('type','?')}` — {a.get('description','')}"
                for a in anomalies[:5]
            ]
            blocks.append(_section_block("*Anomalies:*\n" + "\n".join(lines)))

        blocks.append(_divider())
        blocks.append(_section_block(f"_DataSentinel · Sandbox: `{sandbox}`_"))

        await self._post({"blocks": blocks})

    async def send_ingestion_anomaly_alert(
        self,
        sandbox: str,
        error_rate: float,
        failed_runs: int,
        total_runs: int,
        health_score: float,
        grade: str,
        anomalies: list[dict[str, Any]] | None = None,
    ) -> None:
        has_critical = any(a.get("severity") == "critical" for a in (anomalies or []))
        emoji = _SEVERITY_EMOJI["critical"] if has_critical else _SEVERITY_EMOJI["warning"]
        failure_rate = failed_runs / total_runs if total_runs > 0 else 0.0

        blocks: list[dict[str, Any]] = [
            _header_block(f"{emoji} Ingestion Quality Alert — {sandbox}"),
            _fields_block([
                f"*Error rate:* {error_rate:.2%}",
                f"*Failed runs:* {failed_runs}/{total_runs} ({failure_rate:.1%})",
                f"*Health score:* {health_score:.1f}/100 {_GRADE_EMOJI.get(grade, '')} ({grade})",
            ]),
        ]

        if anomalies:
            lines = [
                f"• {_SEVERITY_EMOJI.get(a.get('severity','info'), '')} `{a.get('type','?')}` flow `{a.get('flow_id','?')[:8]}…` — {a.get('description','')}"
                for a in anomalies[:5]
            ]
            blocks.append(_section_block("*Anomalies:*\n" + "\n".join(lines)))

        blocks.append(_divider())
        blocks.append(_section_block(f"_DataSentinel · Sandbox: `{sandbox}`_"))

        await self._post({"blocks": blocks})

    async def send_health_score_alert(
        self,
        sandbox: str,
        overall_score: float,
        grade: str,
        previous_score: float | None = None,
    ) -> None:
        """Fires when the overall health score drops below a threshold."""
        delta = ""
        if previous_score is not None:
            diff = overall_score - previous_score
            delta = f" (was {previous_score:.1f}, Δ{diff:+.1f})"

        emoji = _SEVERITY_EMOJI["critical"] if overall_score < 60 else _SEVERITY_EMOJI["warning"]
        grade_emoji = _GRADE_EMOJI.get(grade, "")

        blocks: list[dict[str, Any]] = [
            _header_block(f"{emoji} Health Score Degraded — {sandbox}"),
            _section_block(
                f"*Overall score:* {overall_score:.1f}/100 {grade_emoji} Grade *{grade}*{delta}\n"
                f"_Run individual scans for pillar-level details._"
            ),
            _divider(),
            _section_block(f"_DataSentinel · Sandbox: `{sandbox}`_"),
        ]

        await self._post({"blocks": blocks})


# Module-level singleton
slack_notifier = SlackNotifier()
