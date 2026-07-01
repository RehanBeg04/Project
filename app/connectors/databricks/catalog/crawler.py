"""
Unity Catalog crawler.

Traverses: catalog → schema → table → columns
Handles permissions gracefully — skips what it can't access.
Supports crawling ALL catalogs or a specific one.
Production-grade: batched, retried, fully logged.
"""

import asyncio
import hashlib
import logging
import time
from datetime import datetime

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import (
    CatalogInfo,
    ColumnInfo,
    SchemaInfo,
    TableInfo,
    TableType as SDKTableType,
    SecurableType,
)
from databricks.sdk.errors import (
    PermissionDenied,
    NotFound,
    ResourceDoesNotExist,
)
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
    before_sleep_log,
)

from app.connectors.databricks.auth.base import DatabricksCredential
from app.connectors.databricks.catalog.models import (
    AccessStatus,
    CrawlResult,
    DatabricksCatalog,
    DatabricksColumn,
    DatabricksSchema,
    DatabricksTable,
    TableType,
)
from app.connectors.databricks.config import DatabricksConfig
from app.connectors.databricks.exceptions import (
    DatabricksCatalogError,
    DatabricksPermissionError,
)

logger = logging.getLogger(__name__)

# System catalogs we never crawl — Databricks internal
SYSTEM_CATALOGS = {"system", "hive_metastore", "_databricks_internal"}
_SYSTEM_SCHEMAS = {"information_schema"}


def _map_table_type(sdk_type: SDKTableType | None) -> TableType:
    mapping = {
        SDKTableType.MANAGED: TableType.MANAGED,
        SDKTableType.EXTERNAL: TableType.EXTERNAL,
        SDKTableType.VIEW: TableType.VIEW,
        SDKTableType.STREAMING_TABLE: TableType.STREAMING,
        SDKTableType.MATERIALIZED_VIEW: TableType.VIEW,
    }
    return mapping.get(sdk_type, TableType.UNKNOWN)


def _map_column(col: ColumnInfo) -> DatabricksColumn:
    return DatabricksColumn(
        name=col.name or "",
        data_type=col.type_text or str(col.type_name),
        nullable=col.nullable if col.nullable is not None else True,
        comment=col.comment,
        partition_index=col.partition_index,
    )


class DatabricksCrawler:
    """
    Crawls Unity Catalog metadata using the Databricks SDK.

    Key design decisions:
    1. Permission errors are caught per-level and logged — never crash the full crawl
    2. System catalogs/schemas are always skipped
    3. Batched table fetching — avoids overwhelming the API
    4. Retry with exponential backoff on transient failures
    5. Full audit trail in CrawlResult — every skip and error recorded
    """

    def __init__(self, config: DatabricksConfig):
        self._config = config
        self._client: WorkspaceClient | None = None

    def _get_client(self, credential: DatabricksCredential) -> WorkspaceClient:
        """
        Lazily initialize SDK client with current credential.
        Always use the freshest token — credential may have been refreshed.
        """
        return WorkspaceClient(
            host=credential.host,
            token=credential.token,
        )

    async def crawl(self, credential: DatabricksCredential) -> CrawlResult:
        """
        Entry point. Crawls all accessible catalogs or a specific one.

        If DATABRICKS_CATALOG is set → crawl only that catalog
        If empty → discover and crawl ALL accessible catalogs

        Real example:
        - Workspace has catalogs: main, raw_data, analytics, system
        - system → skipped (system catalog)
        - main → crawled → 3 schemas → 47 tables → 312 columns
        - raw_data → permission denied → skipped, logged
        - analytics → crawled → 5 schemas → 89 tables → 567 columns
        """
        start = time.monotonic()
        result = CrawlResult()
        client = self._get_client(credential)

        logger.info(
            "databricks.crawler | Starting schema crawl",
            extra={
                "host": self._config.host,
                "catalog_filter": self._config.catalog or "ALL",
                "schema_filter": self._config.schema_filter or "ALL",
            },
        )

        try:
            if self._config.catalog:
                # Crawl specific catalog only
                catalogs_to_crawl = [self._config.catalog]
            else:
                # Discover all accessible catalogs
                catalogs_to_crawl = await self._list_catalogs(client, result)

            for catalog_name in catalogs_to_crawl:
                catalog_result = await self._crawl_catalog(
                    client, catalog_name, result
                )
                if catalog_result:
                    result.catalogs.append(catalog_result)
                    result.total_catalogs += 1

        except Exception as e:
            logger.error(
                "databricks.crawler | Fatal error during crawl",
                extra={"error": str(e)},
                exc_info=True,
            )
            result.errors.append(f"Fatal crawl error: {e}")

        result.crawl_duration_seconds = time.monotonic() - start
        result.crawled_at = datetime.utcnow()

        logger.info(
            "databricks.crawler | Crawl complete",
            extra={
                "catalogs": result.total_catalogs,
                "schemas": result.total_schemas,
                "tables": result.total_tables,
                "columns": result.total_columns,
                "skipped_catalogs": len(result.skipped_catalogs),
                "skipped_tables": len(result.skipped_tables),
                "errors": len(result.errors),
                "duration_seconds": round(result.crawl_duration_seconds, 2),
                "success_rate": f"{result.success_rate:.1f}%",
            },
        )

        return result

    async def _list_catalogs(
        self, client: WorkspaceClient, result: CrawlResult
    ) -> list[str]:
        """
        List all catalogs the credential can access.
        Filters out system catalogs automatically.
        """
        try:
            catalog_names = []
            # SDK list() is sync — run in thread pool
            catalogs: list[CatalogInfo] = await asyncio.to_thread(
                lambda: list(client.catalogs.list())
            )

            for cat in catalogs:
                if not cat.name:
                    continue
                if cat.name.lower() in SYSTEM_CATALOGS:
                    logger.debug(
                        f"databricks.crawler | Skipping system catalog: {cat.name}"
                    )
                    continue
                catalog_names.append(cat.name)

            logger.info(
                f"databricks.crawler | Discovered {len(catalog_names)} crawlable catalogs",
                extra={"catalogs": catalog_names},
            )
            return catalog_names

        except PermissionDenied as e:
            raise DatabricksPermissionError(
                "Cannot list catalogs. The auth principal needs USE CATALOG privilege "
                "on at least one catalog. Contact your Databricks admin.",
                cause=e,
            )
        except Exception as e:
            raise DatabricksCatalogError(
                f"Failed to list catalogs: {e}", cause=e
            )

    async def _crawl_catalog(
        self,
        client: WorkspaceClient,
        catalog_name: str,
        result: CrawlResult,
    ) -> DatabricksCatalog | None:
        """
        Crawl a single catalog.
        Permission denied → log and skip, don't crash.
        """
        logger.info(f"databricks.crawler | Crawling catalog: {catalog_name}")

        try:
            catalog_info: CatalogInfo = await asyncio.to_thread(
                client.catalogs.get, catalog_name
            )
        except PermissionDenied:
            logger.warning(
                f"databricks.crawler | Permission denied on catalog: {catalog_name}"
            )
            result.skipped_catalogs.append(catalog_name)
            return None
        except NotFound:
            logger.warning(
                f"databricks.crawler | Catalog not found: {catalog_name}"
            )
            result.skipped_catalogs.append(catalog_name)
            return None

        catalog = DatabricksCatalog(
            name=catalog_name,
            comment=catalog_info.comment,
            owner=catalog_info.owner,
        )

        # Get schemas to crawl
        if self._config.schema_filter:
            schemas_to_crawl = [self._config.schema_filter]
        else:
            schemas_to_crawl = await self._list_schemas(
                client, catalog_name, result
            )

        # Crawl schemas concurrently — but cap concurrency to avoid API throttling
        semaphore = asyncio.Semaphore(5)  # Max 5 concurrent schema crawls

        async def crawl_with_semaphore(schema_name: str):
            async with semaphore:
                return await self._crawl_schema(
                    client, catalog_name, schema_name, result
                )

        schema_results = await asyncio.gather(
            *[crawl_with_semaphore(s) for s in schemas_to_crawl],
            return_exceptions=True,
        )

        for schema_result in schema_results:
            if isinstance(schema_result, Exception):
                logger.error(
                    f"databricks.crawler | Schema crawl error in {catalog_name}",
                    extra={"error": str(schema_result)},
                )
                result.errors.append(str(schema_result))
            elif schema_result is not None:
                catalog.schemas.append(schema_result)
                result.total_schemas += 1

        return catalog

    async def _list_schemas(
        self,
        client: WorkspaceClient,
        catalog_name: str,
        result: CrawlResult,
    ) -> list[str]:
        """List all non-system schemas in a catalog."""
        try:
            schemas: list[SchemaInfo] = await asyncio.to_thread(
                lambda: list(client.schemas.list(catalog_name=catalog_name))
            )
            schema_names = [
                s.name for s in schemas
                if s.name and s.name.lower() not in _SYSTEM_SCHEMAS
            ]
            logger.debug(
                f"databricks.crawler | Found {len(schema_names)} schemas in {catalog_name}"
            )
            return schema_names

        except PermissionDenied:
            logger.warning(
                f"databricks.crawler | Permission denied listing schemas in {catalog_name}"
            )
            result.skipped_schemas.append(f"{catalog_name}.*")
            return []

    async def _crawl_schema(
        self,
        client: WorkspaceClient,
        catalog_name: str,
        schema_name: str,
        result: CrawlResult,
    ) -> DatabricksSchema | None:
        """Crawl a single schema — list and introspect all tables."""
        full_schema = f"{catalog_name}.{schema_name}"
        logger.debug(f"databricks.crawler | Crawling schema: {full_schema}")

        try:
            schema_info: SchemaInfo = await asyncio.to_thread(
                client.schemas.get, full_schema
            )
        except PermissionDenied:
            logger.warning(
                f"databricks.crawler | Permission denied on schema: {full_schema}"
            )
            result.skipped_schemas.append(full_schema)
            return None

        schema = DatabricksSchema(
            catalog=catalog_name,
            name=schema_name,
            full_name=full_schema,
            comment=schema_info.comment,
            owner=schema_info.owner,
        )

        # List tables in this schema
        try:
            tables: list[TableInfo] = await asyncio.to_thread(
                lambda: list(
                    client.tables.list(
                        catalog_name=catalog_name,
                        schema_name=schema_name,
                    )
                )
            )
        except PermissionDenied:
            logger.warning(
                f"databricks.crawler | Permission denied listing tables in {full_schema}"
            )
            result.skipped_schemas.append(full_schema)
            return None

        # Process tables in batches
        table_names = [t.name for t in tables if t.name]
        batch_size = self._config.crawl_batch_size

        for i in range(0, len(table_names), batch_size):
            batch = table_names[i: i + batch_size]
            logger.debug(
                f"databricks.crawler | Processing batch {i // batch_size + 1} "
                f"({len(batch)} tables) in {full_schema}"
            )

            batch_results = await asyncio.gather(
                *[
                    self._crawl_table(client, catalog_name, schema_name, t, result)
                    for t in batch
                ],
                return_exceptions=True,
            )

            for table_result in batch_results:
                if isinstance(table_result, Exception):
                    logger.error(
                        f"databricks.crawler | Table error in {full_schema}",
                        extra={"error": str(table_result)},
                    )
                    result.errors.append(str(table_result))
                elif table_result is not None:
                    schema.tables.append(table_result)
                    result.total_tables += 1
                    result.total_columns += len(table_result.columns)

            # Small delay between batches to be a good API citizen
            if i + batch_size < len(table_names):
                await asyncio.sleep(0.1)

        return schema

    @retry(
        retry=retry_if_exception_type(Exception),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=1, max=10),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )
    async def _crawl_table(
        self,
        client: WorkspaceClient,
        catalog_name: str,
        schema_name: str,
        table_name: str,
        result: CrawlResult,
    ) -> DatabricksTable | None:
        """
        Introspect a single table — full column metadata.
        Retried 3 times on transient failures.
        Permission denied → skip gracefully.
        """
        full_name = f"{catalog_name}.{schema_name}.{table_name}"

        try:
            table_info: TableInfo = await asyncio.to_thread(
                client.tables.get, full_name
            )
        except PermissionDenied:
            logger.debug(
                f"databricks.crawler | Permission denied on table: {full_name}"
            )
            result.skipped_tables.append(full_name)
            return None
        except (NotFound, ResourceDoesNotExist):
            logger.debug(
                f"databricks.crawler | Table not found (may have been dropped): {full_name}"
            )
            result.skipped_tables.append(full_name)
            return None

        columns = [
            _map_column(col)
            for col in (table_info.columns or [])
        ]

        table = DatabricksTable(
            catalog=catalog_name,
            schema=schema_name,
            name=table_name,
            full_name=full_name,
            table_type=_map_table_type(table_info.table_type),
            columns=columns,
            comment=table_info.comment,
            owner=table_info.owner,
            data_source_format=(
                table_info.data_source_format.value
                if table_info.data_source_format else None
            ),
            storage_location=table_info.storage_location,
            created_at=(
                datetime.utcfromtimestamp(table_info.created_at / 1000)
                if table_info.created_at else None
            ),
            updated_at=(
                datetime.utcfromtimestamp(table_info.updated_at / 1000)
                if table_info.updated_at else None
            ),
            access_status=AccessStatus.ACCESSIBLE,
        )

        logger.debug(
            f"databricks.crawler | Crawled {full_name}: "
            f"{len(columns)} columns, type={table.table_type.value}"
        )

        return table