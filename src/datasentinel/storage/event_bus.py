"""
DataSentinel event bus — publishes governance events to Redis Streams or Kafka.

Redis Streams is the default and requires no additional infrastructure beyond
the existing Redis cache instance. Switch to Kafka by setting KAFKA_ENABLED=true.

Event topics:
    schema.drift.detected       — one or more schema changes detected
    identity.anomaly.detected   — identity graph anomaly found
    ingestion.anomaly.detected  — ingestion quality issue detected
    health.score.computed       — composite health score updated
"""

from __future__ import annotations

import json
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from typing import Any

import structlog
import redis.asyncio as aioredis

from datasentinel.config import settings

logger = structlog.get_logger(__name__)

# ── Topic constants ────────────────────────────────────────────────────

TOPIC_SCHEMA_DRIFT = "schema.drift.detected"
TOPIC_IDENTITY_ANOMALY = "identity.anomaly.detected"
TOPIC_INGESTION_ANOMALY = "ingestion.anomaly.detected"
TOPIC_HEALTH_SCORE = "health.score.computed"


# ── Abstract interface ─────────────────────────────────────────────────

class EventBus(ABC):
    """Abstract event bus interface."""

    @abstractmethod
    async def publish(self, topic: str, event: dict[str, Any]) -> None: ...

    @abstractmethod
    async def check_connection(self) -> bool: ...

    @abstractmethod
    async def close(self) -> None: ...

    def _envelope(self, event_type: str, payload: dict[str, Any]) -> dict[str, Any]:
        """Wrap a payload in a standard event envelope."""
        return {
            "event_type": event_type,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "source": "datasentinel",
            **payload,
        }


# ── Redis Streams implementation ───────────────────────────────────────

class RedisStreamEventBus(EventBus):
    """
    Event bus backed by Redis Streams (XADD).

    Stream names: {topic_prefix}:{topic}
    Example: datasentinel:schema.drift.detected
    """

    _client: aioredis.Redis | None = None
    _available: bool = False

    async def _get_client(self) -> aioredis.Redis:
        if self._client is None:
            self._client = aioredis.from_url(
                settings.redis.url,
                decode_responses=True,
                socket_connect_timeout=5,
            )
        return self._client

    async def check_connection(self) -> bool:
        try:
            client = await self._get_client()
            await client.ping()
            self._available = True
            logger.info("event_bus.redis_stream.connected")
            return True
        except Exception as e:
            self._available = False
            logger.warning("event_bus.redis_stream.unavailable", error=str(e))
            return False

    async def publish(self, topic: str, event: dict[str, Any]) -> None:
        if not self._available:
            return
        try:
            client = await self._get_client()
            stream = f"{settings.kafka.topic_prefix}:{topic}"
            await client.xadd(stream, {"data": json.dumps(event, default=str)})
            logger.debug("event_bus.published", topic=topic)
        except Exception as e:
            logger.warning("event_bus.publish_failed", topic=topic, error=str(e))

    async def close(self) -> None:
        if self._client:
            await self._client.aclose()
            self._client = None


# ── Kafka implementation (optional) ───────────────────────────────────

class KafkaEventBus(EventBus):
    """
    Event bus backed by Apache Kafka (aiokafka).

    Enabled when KAFKA_ENABLED=true in the environment.
    Topic names: {topic_prefix}.{topic}
    Example: datasentinel.schema.drift.detected
    """

    _producer: Any | None = None
    _available: bool = False

    async def check_connection(self) -> bool:
        try:
            from aiokafka import AIOKafkaProducer  # type: ignore[import]
            self._producer = AIOKafkaProducer(
                bootstrap_servers=settings.kafka.bootstrap_servers,
            )
            await self._producer.start()
            self._available = True
            logger.info("event_bus.kafka.connected")
            return True
        except Exception as e:
            self._available = False
            logger.warning("event_bus.kafka.unavailable", error=str(e))
            return False

    async def publish(self, topic: str, event: dict[str, Any]) -> None:
        if not self._available or not self._producer:
            return
        try:
            full_topic = f"{settings.kafka.topic_prefix}.{topic}"
            value = json.dumps(event, default=str).encode()
            await self._producer.send_and_wait(full_topic, value)
            logger.debug("event_bus.kafka.published", topic=full_topic)
        except Exception as e:
            logger.warning("event_bus.kafka.publish_failed", topic=topic, error=str(e))

    async def close(self) -> None:
        if self._producer:
            await self._producer.stop()
            self._producer = None


# ── Factory ────────────────────────────────────────────────────────────

def _make_event_bus() -> EventBus:
    if settings.kafka.enabled:
        return KafkaEventBus()
    return RedisStreamEventBus()


# Module-level singleton
event_bus: EventBus = _make_event_bus()
