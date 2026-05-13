"""
DataSentinel main entry point.

Starts the FastAPI REST server (with MCP endpoint) using uvicorn.
For pure MCP stdio transport, use: python -m datasentinel.mcp_server
"""

from __future__ import annotations

import structlog
import uvicorn

from datasentinel.config import settings


def main() -> None:
    """Start the DataSentinel server."""
    structlog.configure(
        processors=[
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.add_log_level,
            structlog.dev.ConsoleRenderer(),
        ],
    )

    logger = structlog.get_logger(__name__)
    logger.info(
        "datasentinel.starting",
        host=settings.mcp.host,
        port=settings.mcp.port,
        environment=settings.environment.value,
    )

    uvicorn.run(
        "datasentinel.api.routes:app",
        host=settings.mcp.host,
        port=settings.mcp.port,
        reload=settings.debug,
        log_level="debug" if settings.debug else "info",
    )


if __name__ == "__main__":
    main()
