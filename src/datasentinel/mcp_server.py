"""
DataSentinel MCP Server.

Exposes data governance tools and resources via the Model Context Protocol,
enabling integration with AEP Agent Orchestrator, Cursor, Claude Desktop,
and any MCP-compatible client.
"""

from __future__ import annotations

import asyncio
import json
import sys
from datetime import datetime, timezone

import structlog
from mcp.server import Server
from mcp.server.stdio import stdio_server
from mcp.types import (
    Resource,
    TextContent,
    Tool,
)

from datasentinel.config import settings
from datasentinel.core.health_scorer import HealthScore, health_scorer
from datasentinel.core.identity_analyzer import GraphHealthReport, identity_analyzer
from datasentinel.core.ingestion_monitor import IngestionHealthReport, ingestion_monitor
from datasentinel.core.scanner import governance_scanner
from datasentinel.core.schema_drift import DriftReport, drift_detector

logger = structlog.get_logger(__name__)

# ── Server instance ────────────────────────────────────────────────────
app = Server("datasentinel")

# In-memory state — keyed by sandbox name
# Production: queries served from DatabaseRepository instead
_last_reports: dict[str, DriftReport] = {}
_last_health: dict[str, HealthScore] = {}
_last_identity: dict[str, GraphHealthReport] = {}
_last_ingestion: dict[str, IngestionHealthReport] = {}


# ── Tool definitions ───────────────────────────────────────────────────

@app.list_tools()
async def list_tools() -> list[Tool]:
    """Register all DataSentinel MCP tools."""
    return [
        Tool(
            name="schema_health_check",
            description=(
                "Run a comprehensive schema health scan on an AEP sandbox. "
                "Detects schema drift, breaking changes, identity descriptor issues, "
                "and nesting depth violations."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "sandbox_name": {
                        "type": "string",
                        "description": "AEP sandbox name to scan (e.g., 'prod', 'dev')",
                    },
                    "severity_filter": {
                        "type": "string",
                        "enum": ["critical", "warning", "info", "all"],
                        "default": "all",
                        "description": "Filter results by minimum severity level",
                    },
                },
                "required": ["sandbox_name"],
            },
        ),
        Tool(
            name="detect_drift",
            description=(
                "Compare current schema state against the stored baseline and "
                "identify all changes classified by severity."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "sandbox_name": {
                        "type": "string",
                        "description": "AEP sandbox name",
                    },
                },
                "required": ["sandbox_name"],
            },
        ),
        Tool(
            name="analyze_identity_graph",
            description=(
                "Check the identity graph for anomalies including oversized clusters, "
                "merge velocity spikes, and potential graph collapse indicators."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "sandbox_name": {
                        "type": "string",
                        "description": "AEP sandbox name",
                    },
                    "sample_xids": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "xid": {"type": "string"},
                                "namespace_code": {"type": "string"},
                            },
                            "required": ["xid", "namespace_code"],
                        },
                        "description": "Identity XIDs to sample for cluster analysis",
                    },
                },
                "required": ["sandbox_name"],
            },
        ),
        Tool(
            name="get_health_score",
            description=(
                "Return the composite data health score (0-100) for an AEP sandbox. "
                "Combines schema governance, identity health, and ingestion quality "
                "into a single actionable metric."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "sandbox_name": {
                        "type": "string",
                        "description": "AEP sandbox name",
                    },
                },
                "required": ["sandbox_name"],
            },
        ),
        Tool(
            name="list_issues",
            description=(
                "List all open governance issues detected by DataSentinel, "
                "filterable by severity and component."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "sandbox_name": {
                        "type": "string",
                        "description": "AEP sandbox name",
                    },
                    "severity": {
                        "type": "string",
                        "enum": ["critical", "warning", "info", "all"],
                        "default": "all",
                    },
                },
                "required": ["sandbox_name"],
            },
        ),
        Tool(
            name="check_ingestion_quality",
            description=(
                "Analyze recent dataflow runs for error patterns, volume anomalies, "
                "and ingestion failures in an AEP sandbox. Checks error rates, "
                "run failure rates, and rolling volume baselines."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "sandbox_name": {
                        "type": "string",
                        "description": "AEP sandbox name",
                    },
                    "flow_ids": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": (
                            "Optional: specific dataflow IDs to analyze. "
                            "If omitted, DataSentinel auto-discovers up to 10 flows."
                        ),
                    },
                },
                "required": ["sandbox_name"],
            },
        ),
    ]


# ── Tool handlers ──────────────────────────────────────────────────────

@app.call_tool()
async def call_tool(name: str, arguments: dict) -> list[TextContent]:
    """Route tool calls to the appropriate handler."""
    logger.info("mcp.tool_call", tool=name, arguments=arguments)

    try:
        if name == "schema_health_check":
            return await _handle_schema_health_check(arguments)
        elif name == "detect_drift":
            return await _handle_detect_drift(arguments)
        elif name == "analyze_identity_graph":
            return await _handle_analyze_identity_graph(arguments)
        elif name == "get_health_score":
            return await _handle_get_health_score(arguments)
        elif name == "list_issues":
            return await _handle_list_issues(arguments)
        elif name == "check_ingestion_quality":
            return await _handle_check_ingestion_quality(arguments)
        else:
            return [TextContent(type="text", text=f"Unknown tool: {name}")]
    except Exception as e:
        logger.error("mcp.tool_error", tool=name, error=str(e))
        return [TextContent(
            type="text",
            text=json.dumps({"error": str(e), "tool": name}, indent=2),
        )]


async def _handle_schema_health_check(args: dict) -> list[TextContent]:
    sandbox = args["sandbox_name"]
    severity_filter = args.get("severity_filter", "all")

    report = await drift_detector.run_scan(sandbox)
    _last_reports[sandbox] = report

    result = report.to_dict()

    # Apply severity filter
    if severity_filter != "all":
        result["changes"] = [
            c for c in result["changes"]
            if c["severity"] == severity_filter
        ]

    return [TextContent(type="text", text=json.dumps(result, indent=2))]


async def _handle_detect_drift(args: dict) -> list[TextContent]:
    sandbox = args["sandbox_name"]

    report = await drift_detector.run_scan(sandbox)
    _last_reports[sandbox] = report

    # Build a human-readable summary
    if not report.changes:
        summary = f"No schema drift detected in sandbox '{sandbox}'. All {report.schemas_scanned} schemas match baseline."
    else:
        lines = [
            f"Schema drift detected in sandbox '{sandbox}':",
            f"  Schemas scanned: {report.schemas_scanned}",
            f"  Critical changes: {report.critical_count}",
            f"  Warnings: {report.warning_count}",
            f"  Info: {report.info_count}",
            "",
            "Changes:",
        ]
        for change in report.changes:
            lines.append(
                f"  [{change['severity'].upper()}] {change['schema_title']}: "
                f"{change['description']}"
            )
        summary = "\n".join(lines)

    return [TextContent(type="text", text=summary)]


async def _handle_analyze_identity_graph(args: dict) -> list[TextContent]:
    sandbox = args["sandbox_name"]
    sample_xids = args.get("sample_xids")

    report = await identity_analyzer.analyze(sandbox, sample_xids)
    _last_identity[sandbox] = report

    return [TextContent(type="text", text=json.dumps(report.to_dict(), indent=2))]


async def _handle_get_health_score(args: dict) -> list[TextContent]:
    sandbox = args["sandbox_name"]

    # Use cached reports; run a fresh schema scan if none available
    drift_report = _last_reports.get(sandbox)
    if drift_report is None:
        drift_report = await drift_detector.run_scan(sandbox)
        _last_reports[sandbox] = drift_report

    score = health_scorer.compute(
        sandbox=sandbox,
        drift_report=drift_report,
        identity_report=_last_identity.get(sandbox),
        ingestion_report=_last_ingestion.get(sandbox),
    )
    _last_health[sandbox] = score

    result = score.to_dict()
    result["grade"] = score.grade

    return [TextContent(type="text", text=json.dumps(result, indent=2))]


async def _handle_list_issues(args: dict) -> list[TextContent]:
    sandbox = args["sandbox_name"]
    severity_filter = args.get("severity", "all")

    report = _last_reports.get(sandbox)
    if report is None:
        return [TextContent(
            type="text",
            text=f"No scan data available for sandbox '{sandbox}'. Run schema_health_check first.",
        )]

    issues = report.to_dict()["changes"]
    if severity_filter != "all":
        issues = [i for i in issues if i["severity"] == severity_filter]

    return [TextContent(type="text", text=json.dumps({
        "sandbox": sandbox,
        "total_issues": len(issues),
        "filter": severity_filter,
        "issues": issues,
    }, indent=2))]


async def _handle_check_ingestion_quality(args: dict) -> list[TextContent]:
    sandbox = args["sandbox_name"]
    flow_ids = args.get("flow_ids")

    report = await ingestion_monitor.analyze(sandbox, flow_ids)
    _last_ingestion[sandbox] = report

    return [TextContent(type="text", text=json.dumps(report.to_dict(), indent=2))]


# ── Resource definitions ───────────────────────────────────────────────

@app.list_resources()
async def list_resources() -> list[Resource]:
    """
    List available DataSentinel resources.

    Includes a static overview resource plus per-sandbox resources for
    every sandbox that has been scanned in this session.
    """
    resources = [
        Resource(
            uri="datasentinel://health/overview",
            name="Health overview — all sandboxes",
            description="Current health scores across all scanned sandboxes",
            mimeType="application/json",
        ),
    ]
    for sandbox in _last_reports:
        resources.extend([
            Resource(
                uri=f"datasentinel://health/{sandbox}",
                name=f"Health — {sandbox}",
                description=f"Current health score for AEP sandbox '{sandbox}'",
                mimeType="application/json",
            ),
            Resource(
                uri=f"datasentinel://issues/{sandbox}",
                name=f"Issues — {sandbox}",
                description=f"Open governance issues for AEP sandbox '{sandbox}'",
                mimeType="application/json",
            ),
        ])
    return resources


@app.read_resource()
async def read_resource(uri: str) -> str:
    """Read a DataSentinel resource by URI."""
    if uri == "datasentinel://health/overview":
        return json.dumps(
            {s: score.to_dict() for s, score in _last_health.items()},
            indent=2,
        )

    # Parse datasentinel://{resource_type}/{sandbox}
    if uri.startswith("datasentinel://"):
        path = uri[len("datasentinel://"):]
        parts = path.split("/", 1)
        if len(parts) == 2:
            resource_type, sandbox = parts[0], parts[1]

            if resource_type == "health":
                score = _last_health.get(sandbox)
                if score:
                    result = score.to_dict()
                    result["grade"] = score.grade
                    return json.dumps(result, indent=2)

            elif resource_type == "issues":
                report = _last_reports.get(sandbox)
                if report:
                    return json.dumps({
                        "sandbox": sandbox,
                        "total_issues": len(report.changes),
                        "issues": report.to_dict()["changes"],
                    }, indent=2)

    return json.dumps({"error": f"Resource not found: {uri}"})


# ── Entry point ────────────────────────────────────────────────────────

async def run_stdio() -> None:
    """Run the MCP server over stdio transport."""
    logger.info("mcp_server.starting", transport="stdio")
    sandboxes = [settings.aep.sandbox_name]
    await governance_scanner.start(sandboxes)
    try:
        async with stdio_server() as (read_stream, write_stream):
            await app.run(read_stream, write_stream, app.create_initialization_options())
    finally:
        await governance_scanner.stop()


def main() -> None:
    """CLI entry point for the MCP server."""
    structlog.configure(
        processors=[
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.add_log_level,
            structlog.dev.ConsoleRenderer(),
        ],
    )
    asyncio.run(run_stdio())


if __name__ == "__main__":
    main()
