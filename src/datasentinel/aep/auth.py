"""
Adobe Experience Platform OAuth 2.0 server-to-server authentication.

Uses the Adobe IMS token endpoint with client_credentials grant.
Caches tokens in memory with TTL-based expiry.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field

import httpx
import structlog
from tenacity import retry, stop_after_attempt, wait_exponential

from datasentinel.config import settings

logger = structlog.get_logger(__name__)


@dataclass
class TokenCache:
    """In-memory token cache with expiry tracking."""

    access_token: str = ""
    expires_at: float = 0.0

    @property
    def is_valid(self) -> bool:
        return bool(self.access_token) and time.time() < self.expires_at - 60


@dataclass
class AEPAuthClient:
    """
    Handles OAuth 2.0 server-to-server authentication with Adobe IMS.

    Usage:
        auth = AEPAuthClient()
        token = await auth.get_access_token()
        headers = auth.get_headers()
    """

    _cache: TokenCache = field(default_factory=TokenCache)
    _http_client: httpx.AsyncClient | None = field(default=None, repr=False)

    @property
    def token_url(self) -> str:
        return f"{settings.aep.ims_endpoint}/ims/token/v3"

    async def _get_client(self) -> httpx.AsyncClient:
        if self._http_client is None or self._http_client.is_closed:
            self._http_client = httpx.AsyncClient(timeout=30.0)
        return self._http_client

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=10),
    )
    async def _fetch_token(self) -> tuple[str, int]:
        """Fetch a new access token from Adobe IMS."""
        if not settings.aep.client_id or not settings.aep.org_id:
            raise RuntimeError(
                "AEP credentials are not configured. "
                "Set AEP_CLIENT_ID, AEP_CLIENT_SECRET, and AEP_ORG_ID in your .env file."
            )
        client = await self._get_client()

        payload = {
            "grant_type": "client_credentials",
            "client_id": settings.aep.client_id,
            "client_secret": settings.aep.client_secret.get_secret_value(),
            "scope": "openid,AdobeID,read_organizations,additional_info.projectedProductContext",
        }

        logger.info("aep_auth.requesting_token", endpoint=self.token_url)

        response = await client.post(
            self.token_url,
            data=payload,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )
        response.raise_for_status()

        data = response.json()
        access_token = data["access_token"]
        expires_in = int(data.get("expires_in", settings.aep.token_cache_ttl))

        logger.info("aep_auth.token_acquired", expires_in=expires_in)
        return access_token, expires_in

    async def get_access_token(self) -> str:
        """Return a valid access token, refreshing if expired."""
        if self._cache.is_valid:
            return self._cache.access_token

        access_token, expires_in = await self._fetch_token()
        self._cache = TokenCache(
            access_token=access_token,
            expires_at=time.time() + expires_in,
        )
        return access_token

    async def get_headers(self, sandbox: str | None = None) -> dict[str, str]:
        """Return the full set of headers required for AEP API calls."""
        token = await self.get_access_token()
        return {
            "Authorization": f"Bearer {token}",
            "x-api-key": settings.aep.client_id,
            "x-gw-ims-org-id": settings.aep.org_id,
            "x-sandbox-name": sandbox or settings.aep.sandbox_name,
            "Content-Type": "application/json",
        }

    async def close(self) -> None:
        if self._http_client and not self._http_client.is_closed:
            await self._http_client.aclose()


# Module-level singleton
auth_client = AEPAuthClient()
