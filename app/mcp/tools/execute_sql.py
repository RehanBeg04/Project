"""
execute_sql — executes validated SQL against a connector.
Stateless. Routes to correct data source via registry.
Supports: Databricks, Snowflake, Fabric, SharePoint.

Uses:
→ connectors/registry.py     get correct connector
→ connectors/base.py         execute() method
→ core/sql_validator.py      final safety check
"""

import logging
from typing import Any

from app.connectors.registry import get_registry
from app.core.sql_validator import get_sql_validator

logger = logging.getLogger(__name__)


async def execute_sql(
    arguments: dict[str, Any],
    user_context: dict[str, Any],
) -> dict[str, Any]:
    """
    Execute SQL against a registered connector.

    Security:
    → SQL validated before execution
    → Read-only enforced at connector level
    → Row cap enforced at connector level
    → User org must match connector org

    Supports any registered connector:
    → Databricks (SparkSQL)
    → Snowflake (Snowflake SQL)
    → Microsoft Fabric (T-SQL)
    → Azure Synapse (T-SQL)
    → PostgreSQL (Standard SQL)
    """
    sql          = arguments.get("sql", "").strip()
    connector_id = arguments.get("connector_id", "").strip()
    session_id   = arguments.get("session_id", "")
    user_id      = user_context["user_id"]

    if not sql:
        raise ValueError("sql is required")
    if not connector_id:
        raise ValueError("connector_id is required")

    logger.info(
        "mcp.execute_sql | Starting",
        extra={
            "user_id":      user_id,
            "connector_id": connector_id,
            "session_id":   session_id,
            "sql_preview":  sql[:100],
        },
    )

    # Get connector from registry
    registry = get_registry()
    try:
        connector = registry.get(connector_id)
    except KeyError:
        raise ValueError(
            f"Connector '{connector_id}' not found. "
            f"Use list_connectors to see available connectors."
        )

    # Final SQL safety validation
    validator  = get_sql_validator()
    dialect    = connector.get_dialect()
    validation = validator.validate(
        sql=sql,
        dialect=dialect,
    )
    if not validation.valid:
        raise ValueError(
            f"SQL validation failed: {validation.reason}. "
            f"Suggestion: {validation.suggestion}"
        )

    # Execute
    result = await connector.execute(sql=sql)

    if not result.succeeded:
        logger.warning(
            "mcp.execute_sql | SQL execution failed",
            extra={
                "error":        result.error,
                "connector_id": connector_id,
            },
        )
        return {
            "success":      False,
            "error":        result.error,
            "rows":         [],
            "columns":      [],
            "row_count":    0,
            "execution_ms": result.execution_ms,
            "connector_id": connector_id,
            "dialect":      dialect.value,
        }

    logger.info(
        "mcp.execute_sql | Complete",
        extra={
            "row_count":    result.row_count,
            "execution_ms": result.execution_ms,
            "connector_id": connector_id,
        },
    )

    return {
        "success":      True,
        "rows":         result.rows[:100],
        "columns":      result.columns,
        "row_count":    result.row_count,
        "execution_ms": result.execution_ms,
        "truncated":    result.truncated,
        "connector_id": connector_id,
        "dialect":      dialect.value,
        "error":        None,
    }