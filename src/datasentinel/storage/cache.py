"""
Redis cache layer for DataSentinel.

Caches schema snapshots (TTL: 15 min) and health scores (TTL: 5 min).
Degrades gracefully when Redis is not reachable.
"""

from __future__ import annotations

import json
from typing import Any

import structlog
import redis.asyncio as aioredis

from datasentinel.config import settings

logger = structlog.get_logger(__name__)

_SCHEMA_SNAPSHOT_TTL = 900   # 15 minutes
_HEALTH_SCORE_TTL = 300      # 5 minutes


class CacheClient:
    """
    Async Redis cache client.

    All methods are safe to call when Redis is unavailable — they log a warning
    and return None/no-op rather than raising.
    """

    _client: aioredis.Redis | None = None
    _available: bool = False

    async def _get_client(self) -> aioredis.Redis:
        if self._client is None:
            self._client = aioredis.from_url(
                settings.redis.url,
                decode_responses=True,
                socket_connect_timeout=5,
                socket_timeout=5,
            )
        return self._client

    async def check_connection(self) -> bool:
        """Test Redis connectivity and set the availability flag."""
        try:
            client = await self._get_client()
            await client.ping()
            self._available = True
            logger.info("cache.connection_ok")
            return True
        except Exception as e:
            self._available = False
            logger.warning("cache.unavailable", error=str(e))
            return False

    # ── Generic get / set / delete ─────────────────────────────────────

    async def get(self, key: str) -> Any | None:
        if not self._available:
            return None
        try:
            client = await self._get_client()
            value = await client.get(key)
            return json.loads(value) if value else None
        except Exception as e:
            logger.warning("cache.get_failed", key=key, error=str(e))
            return None

    async def set(self, key: str, value: Any, ttl: int | None = None) -> None:
        if not self._available:
            return
        try:
            client = await self._get_client()
            serialized = json.dumps(value, default=str)
            if ttl:
                await client.setex(key, ttl, serialized)
            else:
                await client.set(key, serialized)
        except Exception as e:
            logger.warning("cache.set_failed", key=key, error=str(e))

    async def delete(self, key: str) -> None:
        if not self._available:
            return
        try:
            client = await self._get_client()
            await client.delete(key)
        except Exception as e:
            logger.warning("cache.delete_failed", key=key, error=str(e))

    # ── Domain helpers ─────────────────────────────────────────────────

    @staticmethod
    def _schema_key(sandbox: str) -> str:
        return f"datasentinel:schema_snapshot:{sandbox}"

    @staticmethod
    def _health_key(sandbox: str) -> str:
        return f"datasentinel:health_score:{sandbox}"

    @staticmethod
    def _identity_key(sandbox: str) -> str:
        return f"datasentinel:identity_report:{sandbox}"

    async def get_schema_snapshot(self, sandbox: str) -> dict[str, Any] | None:
        return await self.get(self._schema_key(sandbox))

    async def set_schema_snapshot(self, sandbox: str, snapshot: dict[str, Any]) -> None:
        await self.set(self._schema_key(sandbox), snapshot, ttl=_SCHEMA_SNAPSHOT_TTL)

    async def get_health_score(self, sandbox: str) -> dict[str, Any] | None:
        return await self.get(self._health_key(sandbox))

    async def set_health_score(self, sandbox: str, score: dict[str, Any]) -> None:
        await self.set(self._health_key(sandbox), score, ttl=_HEALTH_SCORE_TTL)

    async def close(self) -> None:
        if self._client:
            await self._client.aclose()
            self._client = None


# Module-level singleton
cache = CacheClient()
