"""
Query runner — executes SQL against Databricks SQL Warehouse.
Enforces read-only, row cap, timeout.
Returns standardized QueryResult.
"""

import asyncio
import logging
import time

from app.connectors.base import QueryResult
from app.connectors.databricks.config import DatabricksConfig
from app.connectors.databricks.auth.base import DatabricksCredential
from app.connectors.databricks.executor.warehouse import WarehouseConnection
from app.connectors.databricks.exceptions import (
    DatabricksQueryError,
    DatabricksPermissionError,
)

logger = logging.getLogger(_name_)

# Write keywords — never allowed
_WRITE_KEYWORDS = {
    "INSERT", "UPDATE", "DELETE", "DROP",
    "CREATE", "ALTER", "TRUNCATE", "MERGE",
    "REPLACE", "UPSERT",
}


class QueryRunner:
    """
    Executes SQL against Databricks SQL Warehouse.

    Safety guarantees:
    → Read-only enforcement before execution
    → Hard row cap (default 10,000)
    → Query timeout enforcement
    → Consistent error handling
    """

    def _init_(
        self,
        config: DatabricksConfig,
        credential: DatabricksCredential,
    ):
        self._config     = config
        self._credential = credential

    async def execute(
        self,
        sql: str,
        timeout_seconds: int | None = None,
    ) -> QueryResult:
        """
        Execute SQL and return QueryResult.

        Never raises on SQL errors.
        Returns QueryResult with error field set instead.
        Raises only on connection/auth failures.
        """
        timeout = timeout_seconds or self._config.query_timeout_seconds

        # Safety check before anything hits the warehouse
        self._check_read_only(sql)

        logger.info(
            "query_runner | Executing SQL",
            extra={
                "sql_preview": sql[:100],
                "timeout":     timeout,
            },
        )

        start = time.monotonic()

        try:
            # Run sync connector in thread pool
            # databricks-sql-connector is synchronous
            result = await asyncio.wait_for(
                asyncio.to_thread(
                    self._execute_sync, sql
                ),
                timeout=timeout,
            )
            result.execution_ms = int(
                (time.monotonic() - start) * 1000
            )

            logger.info(
                "query_runner | Query complete",
                extra={
                    "row_count":    result.row_count,
                    "truncated":    result.truncated,
                    "execution_ms": result.execution_ms,
                },
            )
            return result

        except asyncio.TimeoutError:
            raise DatabricksQueryError(
                f"Query timed out after {timeout} seconds. "
                f"Try a more specific query or increase timeout.",
                sql=sql,
            )

    def _execute_sync(self, sql: str) -> QueryResult:
        """
        Synchronous execution — runs in thread pool.
        Never call directly — use execute() instead.
        """
        warehouse = WarehouseConnection(
            self._config, self._credential
        )

        with warehouse.cursor() as cursor:
            try:
                cursor.execute(sql)
                columns = [
                    desc[0]
                    for desc in (cursor.description or [])
                ]
                raw_rows = cursor.fetchmany(
                    self._config.max_rows_per_query
                )

                # Check if truncated
                truncated = False
                if len(raw_rows) == self._config.max_rows_per_query:
                    # Try to fetch one more — if exists, was truncated
                    extra = cursor.fetchone()
                    truncated = extra is not None

                rows = [
                    dict(zip(columns, row))
                    for row in raw_rows
                ]

                return QueryResult(
                    rows=rows,
                    columns=columns,
                    row_count=len(rows),
                    execution_ms=0,  # set by caller
                    sql=sql,
                    connector_type="databricks",
                    truncated=truncated,
                    error=None,
                )

            except Exception as e:
                error_msg = str(e)
                logger.error(
                    "query_runner | SQL execution error",
                    extra={"error": error_msg, "sql": sql[:200]},
                )
                return QueryResult(
                    rows=[],
                    columns=[],
                    row_count=0,
                    execution_ms=0,
                    sql=sql,
                    connector_type="databricks",
                    truncated=False,
                    error=error_msg,
                )

    def _check_read_only(self, sql: str) -> None:
        """
        Last line of defense — reject write SQL.
        Called before any execution attempt.
        """
        import re
        cleaned = re.sub(r"/\.?\*/", "", sql, flags=re.DOTALL)
        cleaned = re.sub(r"--[^\n]*", "", cleaned).strip().upper()
        first_word = cleaned.split()[0] if cleaned.split() else ""

        if first_word in _WRITE_KEYWORDS:
            raise DatabricksPermissionError(
                f"Write operation '{first_word}' is not allowed. "
                f"Context OS is read-only.",
            )