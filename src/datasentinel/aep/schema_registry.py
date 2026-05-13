"""
AEP Schema Registry API client.

Provides typed access to XDM schemas, field groups, classes, and data types
through the Schema Registry REST API.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import httpx
import structlog

from datasentinel.aep.auth import auth_client
from datasentinel.config import settings

logger = structlog.get_logger(__name__)

BASE_PATH = "/data/foundation/schemaregistry"


@dataclass
class SchemaInfo:
    """Parsed schema metadata."""

    schema_id: str
    title: str
    description: str
    version: int
    class_id: str
    field_groups: list[str]
    properties: dict[str, Any]
    identity_descriptors: list[dict[str, Any]]
    profile_enabled: bool
    created_at: datetime | None = None
    updated_at: datetime | None = None
    raw: dict[str, Any] = field(default_factory=dict, repr=False)


@dataclass
class FieldGroupInfo:
    """Parsed field group metadata."""

    field_group_id: str
    title: str
    description: str
    properties: dict[str, Any]
    raw: dict[str, Any] = field(default_factory=dict, repr=False)


class SchemaRegistryClient:
    """
    Client for the AEP Schema Registry API.

    Handles pagination, tenant vs global containers, and schema resolution.
    """

    def __init__(self) -> None:
        self._http_client: httpx.AsyncClient | None = None

    async def _get_client(self) -> httpx.AsyncClient:
        if self._http_client is None or self._http_client.is_closed:
            self._http_client = httpx.AsyncClient(
                base_url=settings.aep.platform_endpoint,
                timeout=60.0,
            )
        return self._http_client

    async def _request(
        self,
        method: str,
        path: str,
        sandbox: str | None = None,
        params: dict[str, Any] | None = None,
        accept: str = "application/vnd.adobe.xed-full+json",
    ) -> dict[str, Any]:
        """Make an authenticated request to the Schema Registry API."""
        client = await self._get_client()
        headers = await auth_client.get_headers(sandbox)
        headers["Accept"] = accept

        url = f"{BASE_PATH}{path}"
        logger.debug("schema_registry.request", method=method, url=url)

        response = await client.request(method, url, headers=headers, params=params)
        response.raise_for_status()
        return response.json()

    # ── Schema operations ──────────────────────────────────────────────

    async def list_schemas(
        self,
        sandbox: str | None = None,
        container: str = "tenant",
        limit: int = 50,
    ) -> list[SchemaInfo]:
        """List all schemas in a container (tenant or global)."""
        schemas: list[SchemaInfo] = []
        start: str | None = None

        while True:
            params: dict[str, Any] = {
                "orderby": "title",
                "limit": limit,
            }
            if start:
                params["start"] = start

            data = await self._request(
                "GET",
                f"/{container}/schemas",
                sandbox=sandbox,
                params=params,
                accept="application/vnd.adobe.xed-id+json",
            )

            results = data.get("results", [])
            for raw in results:
                schemas.append(self._parse_schema_summary(raw))

            # Handle pagination
            next_page = data.get("_page", {}).get("next")
            if not next_page or not results:
                break
            start = next_page

        logger.info("schema_registry.listed_schemas", count=len(schemas), container=container)
        return schemas

    async def get_schema(
        self,
        schema_id: str,
        sandbox: str | None = None,
        container: str = "tenant",
    ) -> SchemaInfo:
        """Get full schema details including all resolved field groups."""
        # URL-encode the schema_id ($id)
        encoded_id = schema_id.replace("/", "%2F")
        data = await self._request(
            "GET",
            f"/{container}/schemas/{encoded_id}",
            sandbox=sandbox,
        )
        return self._parse_schema_full(data)

    async def get_schema_audit_log(
        self,
        schema_id: str,
        sandbox: str | None = None,
        container: str = "tenant",
    ) -> list[dict[str, Any]]:
        """Retrieve the audit/change log for a specific schema."""
        encoded_id = schema_id.replace("/", "%2F")
        data = await self._request(
            "GET",
            f"/{container}/schemas/{encoded_id}/audit-log",
            sandbox=sandbox,
            accept="application/json",
        )
        return data.get("entries", [])

    # ── Field group operations ─────────────────────────────────────────

    async def list_field_groups(
        self,
        sandbox: str | None = None,
        container: str = "tenant",
    ) -> list[FieldGroupInfo]:
        """List all field groups in a container."""
        data = await self._request(
            "GET",
            f"/{container}/fieldgroups",
            sandbox=sandbox,
            accept="application/vnd.adobe.xed-id+json",
        )

        field_groups = []
        for raw in data.get("results", []):
            field_groups.append(
                FieldGroupInfo(
                    field_group_id=raw.get("$id", ""),
                    title=raw.get("title", "Untitled"),
                    description=raw.get("description", ""),
                    properties=raw.get("properties", {}),
                    raw=raw,
                )
            )

        logger.info("schema_registry.listed_field_groups", count=len(field_groups))
        return field_groups

    async def get_field_group(
        self,
        field_group_id: str,
        sandbox: str | None = None,
        container: str = "tenant",
    ) -> FieldGroupInfo:
        """Get full field group details."""
        encoded_id = field_group_id.replace("/", "%2F")
        data = await self._request(
            "GET",
            f"/{container}/fieldgroups/{encoded_id}",
            sandbox=sandbox,
        )
        return FieldGroupInfo(
            field_group_id=data.get("$id", ""),
            title=data.get("title", ""),
            description=data.get("description", ""),
            properties=data.get("properties", {}),
            raw=data,
        )

    # ── Descriptor operations (identity fields) ───────────────────────

    async def list_descriptors(
        self,
        sandbox: str | None = None,
        container: str = "tenant",
    ) -> list[dict[str, Any]]:
        """List all schema descriptors (identity, relationship, etc.)."""
        data = await self._request(
            "GET",
            f"/{container}/descriptors",
            sandbox=sandbox,
            accept="application/json",
        )
        return data.get("results", [])

    # ── Parsing helpers ────────────────────────────────────────────────

    def _parse_schema_summary(self, raw: dict[str, Any]) -> SchemaInfo:
        return SchemaInfo(
            schema_id=raw.get("$id", ""),
            title=raw.get("title", "Untitled"),
            description=raw.get("description", ""),
            version=raw.get("version", 0),
            class_id=raw.get("meta:class", ""),
            field_groups=raw.get("meta:extends", []),
            properties={},
            identity_descriptors=[],
            profile_enabled="union" in raw.get("meta:immutableTags", []),
            raw=raw,
        )

    def _parse_schema_full(self, raw: dict[str, Any]) -> SchemaInfo:
        # Extract identity descriptors from allOf / meta:descriptors
        identity_descriptors = []
        for desc in raw.get("meta:descriptors", []):
            if desc.get("@type") == "xdm:descriptorIdentity":
                identity_descriptors.append(desc)

        return SchemaInfo(
            schema_id=raw.get("$id", ""),
            title=raw.get("title", "Untitled"),
            description=raw.get("description", ""),
            version=raw.get("version", 0),
            class_id=raw.get("meta:class", ""),
            field_groups=raw.get("meta:extends", []),
            properties=raw.get("properties", {}),
            identity_descriptors=identity_descriptors,
            profile_enabled="union" in raw.get("meta:immutableTags", []),
            raw=raw,
        )

    async def close(self) -> None:
        if self._http_client and not self._http_client.is_closed:
            await self._http_client.aclose()


# Module-level singleton
schema_registry = SchemaRegistryClient()
