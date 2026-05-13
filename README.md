# DataSentinel

**AI-Powered Data Quality & Schema Governance Agent for Adobe Experience Platform**

DataSentinel is an open-source MCP server that monitors your AEP sandbox for schema drift, identity graph anomalies, and ingestion quality issues — before they break your audiences.

## Why DataSentinel?

75% of organizations cite data quality as their top AI implementation challenge. AEP provides powerful tools for data management, but no proactive, intelligent governance agent. DataSentinel fills that gap.

**What it detects:**
- Schema drift: breaking field changes, removed identity descriptors, excessive nesting
- Identity graph collapse: oversized clusters, merge velocity spikes, namespace fan-out anomalies  
- Ingestion anomalies: error rate trends, volume drops, batch validation failures

**How it integrates:**
- MCP server for AEP Agent Orchestrator, Cursor, Claude Desktop, VS Code
- REST API for Grafana dashboards, CI/CD pipelines, webhooks
- CLI for quick health checks from the terminal

## Quick start

```bash
# Clone
git clone https://github.com/your-org/datasentinel.git && cd datasentinel

# Start infrastructure
docker-compose up -d

# Configure
cp .env.example .env  # Edit with your AEP credentials

# Install
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

# Run
python -m datasentinel.main        # REST API on :8080
python -m datasentinel.mcp_server  # MCP server (stdio)
datasentinel health-check --sandbox prod  # CLI
```

## MCP client setup

Add to your IDE's MCP config:

```json
{
  "mcpServers": {
    "datasentinel": {
      "command": "python",
      "args": ["-m", "datasentinel.mcp_server"]
    }
  }
}
```

Then ask: *"Run a schema health check on my prod sandbox"*

## Architecture

```
MCP Server / REST API
       ↓
AI Governance Engine
  ├── Schema Drift Detector
  ├── Identity Graph Analyzer
  └── Ingestion Quality Monitor
       ↓
AEP API Adapters
  ├── Schema Registry
  ├── Identity Service
  └── Observability Insights
       ↓
Storage & Events
  ├── TimescaleDB (metrics)
  ├── Redis (cache)
  └── Kafka (events)
       ↓
Outputs
  ├── Grafana dashboards
  ├── Slack / PagerDuty alerts
  └── JIRA / GitHub issues
```

## Tech stack

| Component | Technology |
|-----------|-----------|
| Runtime | Python 3.12+ |
| MCP | `mcp` Python SDK |
| API | FastAPI |
| Database | PostgreSQL + TimescaleDB |
| Cache | Redis 7 |
| Events | Apache Kafka / Redis Streams |
| ML | scikit-learn (anomaly detection) |
| LLM | Anthropic Claude (remediation) |
| Monitoring | Grafana + Prometheus |

## Testing

```bash
pytest                    # All tests
pytest tests/unit/        # Unit tests only
pytest --cov=datasentinel # With coverage
```

## License

Apache 2.0
