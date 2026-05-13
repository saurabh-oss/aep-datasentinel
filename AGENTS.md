# DataSentinel — AI Coding Agent Context

## Project overview
DataSentinel is an AI-powered data quality and schema governance agent for Adobe Experience Platform (AEP). It monitors XDM schemas, identity graphs, and data ingestion pipelines for anomalies, drift, and policy violations.

## Architecture
- **MCP server** (`src/datasentinel/mcp_server.py`): Primary integration via Model Context Protocol
- **REST API** (`src/datasentinel/api/routes.py`): FastAPI endpoints for Grafana, CI/CD, webhooks
- **AEP clients** (`src/datasentinel/aep/`): Typed clients for Schema Registry, Identity Service, Observability APIs
- **Core engine** (`src/datasentinel/core/`): Schema drift detector, identity analyzer, health scorer
- **Rules** (`rules/breaking_changes.yaml`): Configurable governance policies

## Key conventions
- Python 3.12+, async/await throughout
- Pydantic v2 for data models, pydantic-settings for configuration
- structlog for structured logging
- All AEP API calls go through the auth client (`aep/auth.py`) for OAuth token management
- Tests in `tests/` using pytest + pytest-asyncio

## AEP API patterns
- All requests require: `Authorization`, `x-api-key`, `x-gw-ims-org-id`, `x-sandbox-name` headers
- Schema Registry: `GET /data/foundation/schemaregistry/tenant/schemas`
- Identity Service: `POST /data/core/identity/clusters/members`
- Schema IDs must be URL-encoded when used in paths (`/` → `%2F`)

## Running locally
```bash
docker-compose up -d          # Start infra
cp .env.example .env          # Configure credentials
pip install -e ".[dev]"       # Install deps
python -m datasentinel.main   # Start REST server
python -m datasentinel.mcp_server  # Start MCP server (stdio)
pytest                        # Run tests
```
