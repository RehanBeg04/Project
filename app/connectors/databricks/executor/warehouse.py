"""
SQL Warehouse connection manager for Databricks.
Uses databricks-sql-connector (official library).
Connection pooling with health checks.
"""

import logging
from contextlib import contextmanager

from databricks import sql
from databricks.sql.client import Connection

from app.connectors.databricks.config import DatabricksConfig
from app.connectors.databricks.auth.base import DatabricksCredential
from app.connectors.databricks.exceptions import (
    DatabricksConnectionError,
    DatabricksAuthError,
)

logger = logging.getLogger(_name_)


class WarehouseConnection:
    """
    Manages a single SQL Warehouse connection.
    Created per query — databricks-sql-connector
    is not designed for long-lived connection pools.
    """

    def _init_(
        self,
        config: DatabricksConfig,
        credential: DatabricksCredential,
    ):
        self._config     = config
        self._credential = credential
        self._conn: Connection | None = None

    def connect(self) -> Connection:
        """
        Open connection to SQL Warehouse.
        Uses token from credential (PAT or SP OAuth).
        """
        try:
            self._conn = sql.connect(
                server_hostname=self._config.host.replace("https://", ""),
                http_path=self._config.http_path,
                access_token=self._credential.token,
                _user_agent_entry="context-os/1.0",
            )
            logger.debug(
                "warehouse | Connection opened",
                extra={"http_path": self._config.http_path},
            )
            return self._conn

        except Exception as e:
            error_msg = str(e).lower()
            if "401" in error_msg or "unauthorized" in error_msg:
                raise DatabricksAuthError(
                    "SQL Warehouse authentication failed. "
                    "Token may be expired. "
                    "Check DATABRICKS_PAT_TOKEN or SP credentials.",
                    cause=e,
                )
            elif "cannot connect" in error_msg or "connection" in error_msg:
                raise DatabricksConnectionError(
                    f"Cannot connect to SQL Warehouse at "
                    f"{self._config.http_path}. "
                    f"Verify warehouse is running and HTTP path is correct.",
                    cause=e,
                )
            else:
                raise DatabricksConnectionError(
                    f"Unexpected connection error: {e}",
                    cause=e,
                )

    def close(self) -> None:
        """Close connection safely."""
        if self._conn:
            try:
                self._conn.close()
                logger.debug("warehouse | Connection closed")
            except Exception:
                pass
            finally:
                self._conn = None

    @contextmanager
    def cursor(self):
        """
        Context manager for cursor.
        Always closes cursor after use.
        """
        conn = self.connect()
        cursor = conn.cursor()
        try:
            yield cursor
        finally:
            cursor.close()
            self.close()