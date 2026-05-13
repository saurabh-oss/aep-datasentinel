"""
DataSentinel CLI.

Usage:
    datasentinel health-check --sandbox prod
    datasentinel scan --sandbox prod --type schema
    datasentinel scan --sandbox prod --type identity
    datasentinel load-rules rules/breaking_changes.yaml
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys

import structlog

from datasentinel.config import settings
from datasentinel.core.health_scorer import health_scorer
from datasentinel.core.identity_analyzer import identity_analyzer
from datasentinel.core.schema_drift import drift_detector


def _configure_logging() -> None:
    structlog.configure(
        processors=[
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.add_log_level,
            structlog.dev.ConsoleRenderer(),
        ],
    )


async def cmd_health_check(sandbox: str) -> None:
    """Run health check and print the score."""
    drift_report = await drift_detector.run_scan(sandbox)
    score = health_scorer.compute(sandbox=sandbox, drift_report=drift_report)

    result = score.to_dict()
    result["grade"] = score.grade
    print(json.dumps(result, indent=2))


async def cmd_scan(sandbox: str, scan_type: str) -> None:
    """Run a specific scan type."""
    if scan_type == "schema":
        report = await drift_detector.run_scan(sandbox)
        print(json.dumps(report.to_dict(), indent=2))
    elif scan_type == "identity":
        report = await identity_analyzer.analyze(sandbox)
        print(json.dumps(report.to_dict(), indent=2))
    else:
        print(f"Unknown scan type: {scan_type}", file=sys.stderr)
        sys.exit(1)


def cmd_load_rules(rules_path: str) -> None:
    """Load and validate governance rules."""
    from pathlib import Path
    drift_detector.load_rules(Path(rules_path))
    print(f"Loaded {len(drift_detector._rules)} rules from {rules_path}")


def main() -> None:
    _configure_logging()

    parser = argparse.ArgumentParser(
        prog="datasentinel",
        description="AI-Powered Data Quality & Schema Governance Agent for AEP",
    )
    subparsers = parser.add_subparsers(dest="command")

    # health-check
    hc_parser = subparsers.add_parser("health-check", help="Run a health check")
    hc_parser.add_argument("--sandbox", default=settings.aep.sandbox_name)

    # scan
    scan_parser = subparsers.add_parser("scan", help="Run a governance scan")
    scan_parser.add_argument("--sandbox", default=settings.aep.sandbox_name)
    scan_parser.add_argument("--type", choices=["schema", "identity"], default="schema")

    # load-rules
    rules_parser = subparsers.add_parser("load-rules", help="Load governance rules")
    rules_parser.add_argument("path", help="Path to rules YAML file")

    # migrate
    subparsers.add_parser("migrate", help="Run database migrations")

    # server
    subparsers.add_parser("serve", help="Start the REST API server")
    subparsers.add_parser("mcp", help="Start the MCP server (stdio)")

    args = parser.parse_args()

    if args.command == "migrate":
        from datasentinel.storage.migrate import main as migrate_main
        migrate_main()
    elif args.command == "health-check":
        asyncio.run(cmd_health_check(args.sandbox))
    elif args.command == "scan":
        asyncio.run(cmd_scan(args.sandbox, args.type))
    elif args.command == "load-rules":
        cmd_load_rules(args.path)
    elif args.command == "serve":
        from datasentinel.main import main as serve_main
        serve_main()
    elif args.command == "mcp":
        from datasentinel.mcp_server import main as mcp_main
        mcp_main()
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
