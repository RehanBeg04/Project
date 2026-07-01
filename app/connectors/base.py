"""
BaseConnector — the contract every data source connector must fulfill.

Pipeline, registry, agents, and services interact with connectors
ONLY through this interface. Never import specific connectors directly.

Design decisions:
- All methods async — connectors hit network
- crawl_schemas() returns CrawlResult — same shape for all connectors
- execute() enforces read-only — no writes ever reach data sources
- get_capabilities() lets pipeline adapt SQL generation per connector
- Errors wrapped in ConnectorError — never let SDK exceptions leak
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
from typing import Any


# ── Enums ─────────────────────────────────────────────────────────────────────

class SQLDialect(str, Enum):
    SPARK_SQL  = "sparksql"     # Databricks
    T_SQL      = "tsql"         # Fabric, Synapse, SQL Server
    SNOWFLAKE  = "snowflake"    # Snowflake
    POSTGRESQL = "postgresql"   # PostgreSQL
    STANDARD   = "standard"     # Generic fallback


class ConnectorType(str, Enum):
    DATABRICKS  = "databricks"
    FABRIC      = "fabric"
    SNOWFLAKE   = "snowflake"
    SYNAPSE     = "synapse"
    POSTGRESQL  = "postgresql"
    SQLSERVER   = "sqlserver"


class ConnectorStatus(str, Enum):
    HEALTHY     = "healthy"
    DEGRADED    = "degraded"   # connected but slow/partial
    UNHEALTHY   = "unhealthy"  # cannot connect
    UNKNOWN     = "unknown"    # never tested


# ── Result Dataclasses ────────────────────────────────────────────────────────

@dataclass
class QueryResult:
    """
    Unified query result shape — identical for all connectors.
    Pipeline never needs to know which connector produced this.
    """
    rows:          list[dict[str, Any]]
    columns:       list[str]
    row_count:     int
    execution_ms:  int
    sql:           str                   = ""
    connector_type: str                  = ""
    truncated:     bool                  = False  # True if row cap hit
    error:         str | None            = None

    @property
    def succeeded(self) -> bool:
        return self.error is None

    @property
    def is_empty(self) -> bool:
        return self.row_count == 0

    def to_llm_sample(self, max_rows: int = 50) -> list[dict]:
        """Returns first N rows for LLM interpretation."""
        return self.rows[:max_rows]


@dataclass
class ConnectorCapabilities:
    """
    What this connector supports.
    Pipeline uses this to adjust SQL generation prompts.
    sql_validator uses this to know what to allow.
    """
    supports_cte:              bool = True
    supports_window_functions: bool = True
    supports_subqueries:       bool = True
    supports_transactions:     bool = False  # always False — read only
    max_rows:                  int  = 10000
    read_only:                 bool = True   # always True — never write
    default_schema:            str  = ""
    default_catalog:           str  = ""


@dataclass
class ConnectionHealth:
    """
    Result of test_connection().
    More detail than a simple bool.
    """
    status:        ConnectorStatus
    latency_ms:    int | None     = None
    error:         str | None     = None
    details:       dict           = field(default_factory=dict)

    @property
    def is_healthy(self) -> bool:
        return self.status == ConnectorStatus.HEALTHY


# ── Exceptions ────────────────────────────────────────────────────────────────

class ConnectorError(Exception):
    """Base exception for all connector errors."""

    def _init_(
        self,
        message: str,
        connector_type: str = "",
        cause: Exception | None = None,
    ):
        super()._init_(message)
        self.message       = message
        self.connector_type = connector_type
        self.cause         = cause

    def _str_(self) -> str:
        base = f"[{self.connector_type}] {self.message}" if self.connector_type else self.message
        if self.cause:
            return f"{base} | Caused by: {type(self.cause)._name_}: {self.cause}"
        return base


class ConnectorAuthError(ConnectorError):
    """Auth failed — bad credentials, expired token."""
    pass


class ConnectorQueryError(ConnectorError):
    """SQL execution failed."""

    def _init_(
        self,
        message: str,
        sql: str = "",
        connector_type: str = "",
        cause: Exception | None = None,
    ):
        super()._init_(message, connector_type, cause)
        self.sql = sql


class ConnectorTimeoutError(ConnectorError):
    """Query or connection timed out."""
    pass


class ConnectorPermissionError(ConnectorError):
    """Insufficient permissions on data source."""
    pass


class ConnectorNotReadyError(ConnectorError):
    """Connector not initialized or unhealthy."""
    pass


# ── Abstract Base ─────────────────────────────────────────────────────────────

class BaseConnector(ABC):
    """
    Abstract base class for all data source connectors.

    Contract:
    - Every method is async
    - execute() is ALWAYS read-only — raises if write SQL detected
    - crawl_schemas() returns standardized CrawlResult
    - Errors are always wrapped in ConnectorError subclasses
    - Never let SDK/driver exceptions leak to pipeline

    Lifecycle:
    1. _init_()           → set config, do NOT connect yet
    2. initialize()         → establish connection, validate auth
    3. test_connection()    → health check (can call anytime)
    4. crawl_schemas()      → bootstrap schema index
    5. execute()            → user query execution
    6. close()              → cleanup connections

    Usage in pipeline:
        connector = registry.get(connector_id)
        await connector.initialize()
        result = await connector.execute(sql)
    """

    def _init_(self, connector_id: str, connector_type: ConnectorType):
        self.connector_id   = connector_id
        self.connector_type = connector_type
        self._initialized   = False

    # ── Lifecycle ──────────────────────────────────────────────────────────────

    @abstractmethod
    async def initialize(self) -> None:
        """
        Establish connection and validate credentials.
        Called once when connector registered or app starts.
        Must set self._initialized = True on success.

        Raises ConnectorAuthError if credentials invalid.
        Raises ConnectorError if connection fails.
        """
        ...

    @abstractmethod
    async def close(self) -> None:
        """
        Cleanup connections and resources.
        Called on app shutdown or connector removal.
        Must be idempotent — safe to call multiple times.
        """
        ...

    # ── Health ─────────────────────────────────────────────────────────────────

    @abstractmethod
    async def test_connection(self) -> ConnectionHealth:
        """
        Verify connector can reach data source.
        Returns ConnectionHealth with status + latency.
        Never raises — always returns ConnectionHealth.

        Called by:
        - /connectors/{id}/test endpoint
        - Health check on startup
        - Sentinel before crawling
        """
        ...

    # ── Metadata ───────────────────────────────────────────────────────────────

    @abstractmethod
    def get_dialect(self) -> SQLDialect:
        """
        SQL dialect for this connector.

        Used by:
        - sql_validator.py → parse with correct dialect
        - llm.py → prompt correct SQL flavor
        """
        ...

    @abstractmethod
    def get_capabilities(self) -> ConnectorCapabilities:
        """
        What this connector supports.

        Used by:
        - pipeline.py → adjust SQL generation
        - sql_validator.py → know what to allow
        """
        ...

    # ── Query Execution ────────────────────────────────────────────────────────

    @abstractmethod
    async def execute(
        self,
        sql: str,
        timeout_seconds: int | None = None,
    ) -> QueryResult:
        """
        Execute SQL and return results.

        Guarantees:
        - ALWAYS read-only — raises ConnectorPermissionError
          if write SQL detected (DROP/DELETE/UPDATE/INSERT/TRUNCATE)
        - ALWAYS enforces row cap from get_capabilities().max_rows
        - ALWAYS returns QueryResult — never raises on SQL errors,
          instead returns QueryResult with error field set
        - ALWAYS records execution_ms

        Raises:
        - ConnectorNotReadyError if not initialized
        - ConnectorTimeoutError if query times out
        - ConnectorAuthError if token expired mid-query
        """
        ...

    # ── Schema Crawl ───────────────────────────────────────────────────────────

    @abstractmethod
    async def crawl_schemas(self):
        """
        Full schema crawl of the data source.
        Returns CrawlResult from catalog/models.py.

        Called by:
        - Bootstrap script (once, manually)
        - /connectors/{id}/crawl endpoint (manual re-crawl)
        - Sentinel (lightweight version — override crawl_schemas_lightweight)

        Must handle:
        - Permission denied on individual catalogs/schemas → skip, log
        - Partial failures → record in CrawlResult.errors
        - Never crash on single table failure
        """
        ...

    async def crawl_schemas_lightweight(self):
        """
        Lightweight crawl for Sentinel — structure only, no deep metadata.
        Default: calls full crawl_schemas().
        Override in connectors where a cheaper API exists.

        Sentinel only needs:
        - table full_name
        - column names + types
        - Enough to compute MD5 fingerprint

        Databricks override: SHOW TABLES + DESCRIBE only
        No need for full DESCRIBE TABLE EXTENDED
        """
        return await self.crawl_schemas()

    # ── Guard ──────────────────────────────────────────────────────────────────

    def _assert_initialized(self) -> None:
        """Call at start of execute() and crawl_schemas()."""
        if not self._initialized:
            raise ConnectorNotReadyError(
                "Connector not initialized. Call initialize() first.",
                connector_type=self.connector_type.value,
            )

    def _assert_read_only(self, sql: str) -> None:
        """
        Reject any write SQL before it reaches the data source.
        Last line of defense after sql_validator.py.

        This runs at connector level so even if validator
        is bypassed somehow, writes can never happen.
        """
        sql_upper = sql.strip().upper()

        # Strip leading comments
        import re
        sql_stripped = re.sub(r"/\.?\*/", "", sql_upper, flags=re.DOTALL)
        sql_stripped = re.sub(r"--[^\n]*", "", sql_stripped).strip()

        write_keywords = (
            "INSERT", "UPDATE", "DELETE", "DROP",
            "CREATE", "ALTER", "TRUNCATE", "MERGE",
            "REPLACE", "UPSERT",
        )

        first_word = sql_stripped.split()[0] if sql_stripped.split() else ""

        if first_word in write_keywords:
            raise ConnectorPermissionError(
                f"Write operation '{first_word}' is not allowed. "
                f"Context OS is read-only.",
                connector_type=self.connector_type.value,
            )

    def _repr_(self) -> str:
        return (
            f"{self._class.name_}("
            f"id={self.connector_id}, "
            f"type={self.connector_type.value}, "
            f"initialized={self._initialized})"
        )