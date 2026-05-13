# DataSentinel — AI Coding Agent Context

## Project overview
DataSentinel is an AI-powered data quality and schema governance agent for Adobe Experience Platform (AEP). It monitors XDM schemas, identity graphs, and data ingestion pipelines for anomalies, drift, and policy violations.

## Architecture
- **MCP server** (`src/datasentinel/mcp_server.py`): Primary integration via Model Context Protocol
- **REST API** (`src/datasentinel/api/routes.py`): FastAPI endpoints for Grafana, CI/CD, webhooks
- **AEP clients** (`src/datasentinel/aep/`): Typed clients for Schema Registry, Identity Service, Observability APIs
- **Core engine** (`src/datasentinel/core/`):
  - `schema_drift.py` — XDM schema drift detection with severity classification
  - `identity_analyzer.py` — Identity graph anomaly detection (oversized clusters, merge velocity)
  - `ingestion_monitor.py` — Dataflow error rate and volume anomaly monitoring (Isolation Forest + z-score fallback)
  - `health_scorer.py` — Composite 0-100 health score from all three pillars (weights: schema 40%, identity 35%, ingestion 25%)
  - `alerting.py` — Alert router: dispatches Slack + PagerDuty notifications from scan results
  - `scanner.py` — Background async scheduler; runs all three pillar scans on configurable intervals
- **Notifications** (`src/datasentinel/notifications/`):
  - `slack.py` — Block Kit webhook alerts for drift, identity, ingestion, and health score events
  - `pagerduty.py` — PagerDuty Events API v2 trigger/resolve with stable dedup keys per (sandbox, event_type)
- **Storage** (`src/datasentinel/storage/`): SQLAlchemy/TimescaleDB, Redis cache, Redis Streams / Kafka event bus
- **Models** (`src/datasentinel/models/anomaly_detector.py`): Isolation Forest volume anomaly detector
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

## Background scanner
`GovernanceScanner` (singleton `governance_scanner`) runs three concurrent asyncio loops per sandbox:

| Loop | Default interval | Stagger |
|---|---|---|
| Schema drift | 15 min | immediate |
| Identity graph | 30 min | +10 s |
| Ingestion quality | 10 min | +20 s |

Started automatically on API/MCP server startup. Sandboxes scanned = `settings.aep.sandbox_name` by default.
Alerts are routed after each scan via `alert_router`.

## Alert routing
`AlertRouter` (`core/alerting.py`) fires:
- **Slack**: always when anomalies are present (Block Kit messages)
- **PagerDuty**: trigger on critical-severity anomalies; auto-resolve on clean scans

Configure via environment: `SLACK_WEBHOOK_URL`, `PAGERDUTY_ROUTING_KEY`.

## Running locally
```bash
docker-compose up -d          # Start infra (Postgres, Redis, Prometheus, Grafana)
cp .env.example .env          # Configure credentials
pip install -e ".[dev]"       # Install deps
python -m datasentinel.main   # Start REST server (includes background scanner)
python -m datasentinel.mcp_server  # Start MCP server with background scanner
pytest                        # Run tests
```
