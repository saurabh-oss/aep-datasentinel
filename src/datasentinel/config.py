"""
DataSentinel configuration — loaded from environment variables or .env file.
"""

from __future__ import annotations

from enum import Enum
from pathlib import Path

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Environment(str, Enum):
    LOCAL = "local"
    STAGING = "staging"
    PRODUCTION = "production"


class AEPSettings(BaseSettings):
    """Adobe Experience Platform connection settings."""

    client_id: str = Field(default="", alias="AEP_CLIENT_ID")
    client_secret: SecretStr = Field(default=SecretStr(""), alias="AEP_CLIENT_SECRET")
    org_id: str = Field(default="", alias="AEP_ORG_ID")
    sandbox_name: str = Field(default="prod", alias="AEP_SANDBOX_NAME")
    ims_endpoint: str = Field(
        default="https://ims-na1.adobelogin.com",
        alias="AEP_IMS_ENDPOINT",
    )
    platform_endpoint: str = Field(
        default="https://platform.adobe.io",
        alias="AEP_PLATFORM_ENDPOINT",
    )
    token_cache_ttl: int = Field(default=3300, description="OAuth token cache TTL in seconds")


class DatabaseSettings(BaseSettings):
    """PostgreSQL / TimescaleDB settings."""

    host: str = Field(default="localhost", alias="POSTGRES_HOST")
    port: int = Field(default=5432, alias="POSTGRES_PORT")
    database: str = Field(default="datasentinel", alias="POSTGRES_DB")
    user: str = Field(default="datasentinel", alias="POSTGRES_USER")
    password: SecretStr = Field(default=SecretStr("changeme"), alias="POSTGRES_PASSWORD")

    @property
    def dsn(self) -> str:
        return (
            f"postgresql+asyncpg://{self.user}:{self.password.get_secret_value()}"
            f"@{self.host}:{self.port}/{self.database}"
        )


class RedisSettings(BaseSettings):
    """Redis cache and event stream settings."""

    url: str = Field(default="redis://localhost:6379/0", alias="REDIS_URL")


class KafkaSettings(BaseSettings):
    """Apache Kafka settings (optional — Redis Streams used as fallback)."""

    bootstrap_servers: str = Field(
        default="localhost:9092",
        alias="KAFKA_BOOTSTRAP_SERVERS",
    )
    topic_prefix: str = Field(default="datasentinel", alias="KAFKA_TOPIC_PREFIX")
    enabled: bool = Field(default=False, alias="KAFKA_ENABLED")


class LLMSettings(BaseSettings):
    """LLM provider settings for the remediation engine."""

    anthropic_api_key: SecretStr | None = Field(default=None, alias="ANTHROPIC_API_KEY")
    openai_api_key: SecretStr | None = Field(default=None, alias="OPENAI_API_KEY")
    model: str = Field(default="claude-sonnet-4-6", alias="LLM_MODEL")
    max_tokens: int = Field(default=2048, alias="LLM_MAX_TOKENS")


class NotificationSettings(BaseSettings):
    """Notification integration settings."""

    slack_webhook_url: str | None = Field(default=None, alias="SLACK_WEBHOOK_URL")
    jira_base_url: str | None = Field(default=None, alias="JIRA_BASE_URL")
    jira_api_token: SecretStr | None = Field(default=None, alias="JIRA_API_TOKEN")
    jira_project_key: str = Field(default="DS", alias="JIRA_PROJECT_KEY")
    pagerduty_routing_key: str | None = Field(default=None, alias="PAGERDUTY_ROUTING_KEY")


class MCPSettings(BaseSettings):
    """MCP server settings."""

    transport: str = Field(default="streamable-http", alias="MCP_TRANSPORT")
    port: int = Field(default=8080, alias="MCP_PORT")
    host: str = Field(default="0.0.0.0", alias="MCP_HOST")


class ScanSettings(BaseSettings):
    """Governance scan scheduling settings."""

    schema_scan_interval_minutes: int = Field(default=15)
    identity_scan_interval_minutes: int = Field(default=30)
    ingestion_scan_interval_minutes: int = Field(default=10)
    health_score_ttl_seconds: int = Field(default=300)


class Settings(BaseSettings):
    """Root settings — aggregates all sub-settings."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    environment: Environment = Field(default=Environment.LOCAL, alias="ENVIRONMENT")
    debug: bool = Field(default=False, alias="DEBUG")
    rules_path: Path = Field(default=Path("rules/breaking_changes.yaml"), alias="RULES_PATH")

    aep: AEPSettings = AEPSettings()  # type: ignore[call-arg]
    database: DatabaseSettings = DatabaseSettings()
    redis: RedisSettings = RedisSettings()
    kafka: KafkaSettings = KafkaSettings()
    llm: LLMSettings = LLMSettings()
    notifications: NotificationSettings = NotificationSettings()
    mcp: MCPSettings = MCPSettings()
    scan: ScanSettings = ScanSettings()


# Singleton — import this from anywhere
settings = Settings()  # type: ignore[call-arg]
