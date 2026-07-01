"""
validate_sql — three-layer SQL validation.
Must be called before execute_sql.

Uses:
→ core/sql_validator.py  syntax + grounding + safety
→ connectors/registry.py get dialect for connector
"""

import logging
from typing import Any

from app.core.sql_validator import get_sql_validator
from app.connectors.registry import get_registry

logger = logging.getLogger(__name__)


async def validate_sql(
    arguments: dict[str, Any],
    user_context: dict[str, Any],
) -> dict[str, Any]:
    """
    Validate SQL before execution.

    Layer 1: Syntax (sqlglot dialect-aware parse)
    Layer 2: Schema grounding (tables/columns exist)
    Layer 3: Safety (no write operations)

    Returns valid=true or valid=false with reason.
    """
    sql          = arguments.get("sql", "").strip()
    connector_id = arguments.get("connector_id", "").strip()

    if not sql:
        raise ValueError("sql is required")
    if not connector_id:
        raise ValueError("connector_id is required")

    registry  = get_registry()
    validator = get_sql_validator()

    try:
        connector = registry.get(connector_id)
        dialect   = connector.get_dialect()
    except KeyError:
        raise ValueError(
            f"Connector '{connector_id}' not found."
        )

    result = validator.validate(
        sql=sql,
        dialect=dialect,
    )

    logger.info(
        "mcp.validate_sql | Result",
        extra={
            "valid":        result.valid,
            "layer":        result.layer,
            "connector_id": connector_id,
        },
    )

    return {
        "valid":      result.valid,
        "reason":     result.reason,
        "suggestion": result.suggestion,
        "layer":      result.layer,
        "dialect":    dialect.value,
    }