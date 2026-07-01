"""
DatabricksConnector — full implementation of BaseConnector.

Wires together:
→ Auth (PAT or Service Principal)
→ Schema Crawler (SQL-based)
→ Catalog Embedder (pgvector + Postgres)
→ Query Executor (SQL Warehouse)

This is the single entry point for all Databricks operations.
Pipeline and agents interact only through this class.
"""

import logging
import time
import uuid

from sqlalchemy.ext.asyncio import AsyncSession

from app.connectors.base import (
    BaseConnector,
    ConnectorCapabilities,
    ConnectorStatus,
    ConnectorType,
    ConnectionHealth,
    QueryResult,
    SQLDialect,
)
from app.connectors.databricks.auth.base import DatabricksCredential
from app.connectors.databricks.auth.factory import create_auth_provider
from app.connectors.databricks.catalog.crawler import DatabricksCrawler
from app.connectors.databricks.catalog.embedder import get_catalog_embedder
from app.connectors.databricks.catalog.models import CrawlResult
from app.connectors.databricks.config import (
    DatabricksConfig,
    get_databricks_config,
)
from app.connectors.databricks.exceptions import (
    DatabricksAuthError,
    DatabricksConnectionError,
)
from app.connectors.databricks.executor.query_runner import QueryRunner
from app.connectors.databricks.executor.result_parser import get_result_parser

logger = logging.getLogger(__name__)


class DatabricksConnector(BaseConnector):
    """
    Full Databricks connector implementing BaseConnector ABC.

    Lifecycle:
    1. _init_()         → set config, no connection yet
    2. initialize()       → authenticate, validate
    3. bootstrap_crawl()  → full schema crawl (manual, once)
    4. execute()          → user query execution (per request)
    5. test_connection()  → health check (anytime)
    6. close()            → cleanup

    Thread safety:
    → Credential stored as instance var
    → Re-authenticated if expired before each execute()
    → Safe for concurrent requests
    """

    def _init_(
        self,
        connector_id: str,
        config: DatabricksConfig | None = None,
    ):
        super()._init_(
            connector_id=connector_id,
            connector_type=ConnectorType.DATABRICKS,
        )
        self._config      = config or get_databricks_config()
        self._auth        = create_auth_provider(self._config)
        self._credential: DatabricksCredential | None = None
        self._crawler     = DatabricksCrawler(self._config)
        self._embedder    = get_catalog_embedder()
        self._parser      = get_result_parser()

    # ── Lifecycle ──────────────────────────────────────────────

    async def initialize(self) -> None:
        """
        Authenticate and validate connection.
        Called once at startup or when connector registered.
        """
        logger.info(
            "databricks | Initializing connector",
            extra={
                "connector_id": self.connector_id,
                "host":         self._config.host,
                "auth_mode":    self._config.auth_mode.value,
            },
        )

        self._config.validate_for_auth_mode()
        self._credential = await self._auth.authenticate()
        self._initialized = True

        logger.info(
            "databricks | Connector initialized",
            extra={
                "connector_id": self.connector_id,
                "auth_mode":    self._credential.auth_mode,
            },
        )

    async def close(self) -> None:
        """Cleanup — nothing persistent to close for Databricks."""
        self._credential  = None
        self._initialized = False
        logger.info(
            "databricks | Connector closed",
            extra={"connector_id": self.connector_id},
        )

    # ── Health ─────────────────────────────────────────────────

    async def test_connection(self) -> ConnectionHealth:
        """
        Test connection by validating credential.
        Never raises — always returns ConnectionHealth.
        """
        start = time.monotonic()
        try:
            if not self._credential:
                self._credential = await self._auth.authenticate()

            is_valid = await self._auth.validate(self._credential)
            if not is_valid:
                self._credential = await self._auth.refresh(
                    self._credential
                )

            latency = int((time.monotonic() - start) * 1000)
            return ConnectionHealth(
                status=ConnectorStatus.HEALTHY,
                latency_ms=latency,
                details={
                    "host":      self._config.host,
                    "auth_mode": self._config.auth_mode.value,
                },
            )

        except DatabricksAuthError as e:
            return ConnectionHealth(
                status=ConnectorStatus.UNHEALTHY,
                error=str(e),
                details={"reason": "auth_failed"},
            )
        except DatabricksConnectionError as e:
            return ConnectionHealth(
                status=ConnectorStatus.UNHEALTHY,
                error=str(e),
                details={"reason": "connection_failed"},
            )
        except Exception as e:
            return ConnectionHealth(
                status=ConnectorStatus.UNHEALTHY,
                error=f"Unexpected error: {e}",
            )

    # ── Metadata ───────────────────────────────────────────────

    def get_dialect(self) -> SQLDialect:
        return SQLDialect.SPARK_SQL

    def get_capabilities(self) -> ConnectorCapabilities:
        return ConnectorCapabilities(
            supports_cte=True,
            supports_window_functions=True,
            supports_subqueries=True,
            supports_transactions=False,
            max_rows=self._config.max_rows_per_query,
            read_only=True,
            default_catalog=self._config.catalog,
        )

    # ── Query Execution ────────────────────────────────────────

    async def execute(
        self,
        sql: str,
        timeout_seconds: int | None = None,
    ) -> QueryResult:
        """
        Execute SQL against Databricks SQL Warehouse.

        Refreshes token if expired before execution.
        Read-only enforced at runner level.
        """
        self._assert_initialized()
        self._assert_read_only(sql)

        # Refresh token if needed
        await self._ensure_fresh_credential()

        runner = QueryRunner(
            config=self._config,
            credential=self._credential,
        )

        return await runner.execute(sql, timeout_seconds)

    # ── Schema Crawl ───────────────────────────────────────────

    async def crawl_schemas(self) -> CrawlResult:
        """
        Full schema crawl — returns CrawlResult.
        Does NOT embed — call bootstrap_crawl() for full pipeline.
        """
        self._assert_initialized()
        await self._ensure_fresh_credential()

        return await self._crawler.crawl(self._credential)

    async def bootstrap_crawl(
        self,
        db: AsyncSession,
        connector_uuid: uuid.UUID,
    ) -> dict:
        """
        Full bootstrap pipeline:
        1. Crawl all schemas
        2. Embed each table → pgvector
        3. Store fingerprints → Postgres
        4. Generate MD files → context_docs/

        Call this ONCE when connector first registered.
        After this, Schema Sentinel maintains freshness.

        Returns summary of what was crawled and embedded.
        """
        self._assert_initialized()
        await self._ensure_fresh_credential()

        logger.info(
            "databricks | Starting bootstrap crawl",
            extra={
                "connector_id": self.connector_id,
                "connector_uuid": str(connector_uuid),
            },
        )

        # Step 1 — Crawl
        crawl_result = await self._crawler.crawl(self._credential)

        logger.info(
            "databricks | Crawl complete — starting embedding",
            extra={
                "tables": crawl_result.total_tables,
                "schemas": crawl_result.total_schemas,
            },
        )

        # Step 2 — Embed + Store
        embed_result = await self._embedder.embed_crawl_result(
            db=db,
            connector_id=connector_uuid,
            crawl_result=crawl_result,
            save_md_files=True,
        )

        return {
            "crawl": {
                "catalogs":  crawl_result.total_catalogs,
                "schemas":   crawl_result.total_schemas,
                "tables":    crawl_result.total_tables,
                "columns":   crawl_result.total_columns,
                "skipped":   len(crawl_result.skipped_tables),
                "errors":    len(crawl_result.errors),
                "duration":  crawl_result.crawl_duration_seconds,
            },
            "embedding": embed_result,
        }

    # ── Internal ───────────────────────────────────────────────

    async def _ensure_fresh_credential(self) -> None:
        """
        Check if credential is still valid.
        Refresh if expired or within buffer window.
        Called before every execute() and crawl.
        """
        if not self._credential:
            self._credential = await self._auth.authenticate()
            return

        is_valid = await self._auth.validate(self._credential)
        if not is_valid:
            logger.info(
                "databricks | Credential expiring — refreshing",
                extra={"connector_id": self.connector_id},
            )
            self._credential = await self._auth.refresh(
                self._credential
            )