"""
AEP Identity Service API client.

Provides access to identity graphs, namespace listings, and cluster
membership queries for monitoring identity graph health.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import httpx
import structlog

from datasentinel.aep.auth import auth_client
from datasentinel.config import settings

logger = structlog.get_logger(__name__)

BASE_PATH = "/data/core/identity"


@dataclass
class IdentityNamespace:
    """An identity namespace definition."""

    namespace_id: int
    code: str
    name: str
    description: str
    id_type: str  # "COOKIE", "CROSS_DEVICE", "CUSTOM", etc.
    status: str


@dataclass
class IdentityCluster:
    """A set of linked identities."""

    xid: str
    linked_xids: list[str]
    namespace_code: str
    cluster_size: int


class IdentityServiceClient:
    """
    Client for the AEP Identity Service API.

    Monitors identity graph health by checking cluster sizes,
    namespace linkage patterns, and merge velocity.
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
        json_body: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        client = await self._get_client()
        headers = await auth_client.get_headers(sandbox)

        url = f"{BASE_PATH}{path}"
        logger.debug("identity_service.request", method=method, url=url)

        response = await client.request(
            method, url, headers=headers, params=params, json=json_body
        )
        response.raise_for_status()
        return response.json()

    # ── Namespace operations ───────────────────────────────────────────

    async def list_namespaces(self, sandbox: str | None = None) -> list[IdentityNamespace]:
        """List all identity namespaces for the organization."""
        org_id = settings.aep.org_id.split("@")[0]
        data = await self._request("GET", f"/orgs/{org_id}/identities", sandbox=sandbox)

        namespaces = []
        for ns in data if isinstance(data, list) else data.get("results", []):
            namespaces.append(
                IdentityNamespace(
                    namespace_id=ns.get("id", 0),
                    code=ns.get("code", ""),
                    name=ns.get("name", ""),
                    description=ns.get("description", ""),
                    id_type=ns.get("idType", "UNKNOWN"),
                    status=ns.get("status", "UNKNOWN"),
                )
            )

        logger.info("identity_service.listed_namespaces", count=len(namespaces))
        return namespaces

    # ── Cluster operations ─────────────────────────────────────────────

    async def get_cluster_members(
        self,
        xid: str,
        namespace_code: str,
        sandbox: str | None = None,
    ) -> IdentityCluster:
        """
        Get all identities linked to a given identity (cluster members).

        This reveals the identity graph shape around a single node.
        """
        data = await self._request(
            "POST",
            "/clusters/members",
            sandbox=sandbox,
            json_body={
                "xids": [{"xid": xid, "namespace": {"code": namespace_code}}],
                "graph-type": "Private Graph",
            },
        )

        linked = []
        cluster_data = data.get("clusters", [{}])[0] if data.get("clusters") else {}
        for member in cluster_data.get("xids", []):
            linked.append(member.get("xid", ""))

        return IdentityCluster(
            xid=xid,
            linked_xids=linked,
            namespace_code=namespace_code,
            cluster_size=len(linked),
        )

    async def get_cluster_members_batch(
        self,
        identities: list[dict[str, str]],
        sandbox: str | None = None,
    ) -> list[IdentityCluster]:
        """
        Batch query for cluster members across multiple identities.

        Args:
            identities: List of {"xid": "...", "namespace_code": "..."} dicts.
        """
        xids_payload = [
            {"xid": identity["xid"], "namespace": {"code": identity["namespace_code"]}}
            for identity in identities
        ]

        data = await self._request(
            "POST",
            "/clusters/members",
            sandbox=sandbox,
            json_body={
                "xids": xids_payload,
                "graph-type": "Private Graph",
            },
        )

        clusters = []
        for cluster_data in data.get("clusters", []):
            xids = cluster_data.get("xids", [])
            primary_xid = xids[0].get("xid", "") if xids else ""
            clusters.append(
                IdentityCluster(
                    xid=primary_xid,
                    linked_xids=[x.get("xid", "") for x in xids],
                    namespace_code=xids[0].get("namespace", {}).get("code", "") if xids else "",
                    cluster_size=len(xids),
                )
            )

        return clusters

    # ── Identity mapping ───────────────────────────────────────────────

    async def get_identity_mapping(
        self,
        xid: str,
        namespace_code: str,
        target_namespace: str,
        sandbox: str | None = None,
    ) -> list[dict[str, Any]]:
        """Get identity mappings from one namespace to another."""
        data = await self._request(
            "GET",
            "/mapping",
            sandbox=sandbox,
            params={
                "xid": xid,
                "namespace": namespace_code,
                "targetNs": target_namespace,
            },
        )
        return data.get("mappings", [])

    async def close(self) -> None:
        if self._http_client and not self._http_client.is_closed:
            await self._http_client.aclose()


# Module-level singleton
identity_service = IdentityServiceClient()
