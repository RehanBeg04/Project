"""
ConnectorRegistry — maps connector_id to live connector instance.

Loaded at FastAPI startup from RegisteredConnector DB table.
Pipeline always goes through registry — never imports connectors directly.

Thread-safe reads. Writes protected by asyncio.Lock.
"""

import asyncio
import logging
from typing import Iterator

from app.connectors.base import BaseConnector, ConnectorType

logger = logging.getLogger(__name__)


class ConnectorRegistry:
    """
    In-memory registry of initialized connectors.

    Lifecycle:
    1. App starts
    2. load_from_db() called in lifespan
    3. All active connectors initialized
    4. Pipeline calls registry.get(connector_id)
    5. On connector add/remove → registry updated live
    """

    def _init_(self):
        self._connectors: dict[str, BaseConnector] = {}
        self._lock = asyncio.Lock()

    async def register(
        self,
        connector_id: str,
        connector: BaseConnector,
        initialize: bool = True,
    ) -> None:
        """
        Register and optionally initialize a connector.
        Replaces existing connector with same ID.
        """
        if initialize:
            await connector.initialize()
            logger.info(
                "registry | Connector initialized",
                extra={
                    "connector_id":   connector_id,
                    "connector_type": connector.connector_type.value,
                },
            )

        async with self._lock:
            self._connectors[connector_id] = connector

        logger.info(
            "registry | Connector registered",
            extra={"connector_id": connector_id},
        )

    async def unregister(self, connector_id: str) -> None:
        """Remove connector and close its connections."""
        async with self._lock:
            connector = self._connectors.pop(connector_id, None)

        if connector:
            await connector.close()
            logger.info(
                "registry | Connector unregistered",
                extra={"connector_id": connector_id},
            )

    def get(self, connector_id: str) -> BaseConnector:
        """
        Get connector by ID.
        Raises KeyError if not found — pipeline must handle this.
        """
        connector = self._connectors.get(connector_id)
        if connector is None:
            raise KeyError(
                f"Connector '{connector_id}' not found in registry. "
                f"Available: {list(self._connectors.keys())}"
            )
        return connector

    def get_by_type(self, connector_type: ConnectorType) -> list[BaseConnector]:
        """Get all connectors of a specific type."""
        return [
            c for c in self._connectors.values()
            if c.connector_type == connector_type
        ]

    def list_all(self) -> list[BaseConnector]:
        return list(self._connectors.values())

    def _len_(self) -> int:
        return len(self._connectors)

    def _iter_(self) -> Iterator[BaseConnector]:
        return iter(self._connectors.values())

    def _contains_(self, connector_id: str) -> bool:
        return connector_id in self._connectors


# Module-level singleton
_registry: ConnectorRegistry | None = None


def get_registry() -> ConnectorRegistry:
    global _registry
    if _registry is None:
        _registry = ConnectorRegistry()
    return _registry