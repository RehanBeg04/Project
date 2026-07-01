"""
Databricks-specific exceptions.

Rules:
- Never expose raw SDK exceptions to API consumers.
- Preserve root cause internally for logging/debugging.
- Keep messages safe for user-facing responses.
"""

from typing import Any


class DatabricksBaseError(Exception):
    """
    Base class for all Databricks connector errors.
    """

    error_code = "DATABRICKS_ERROR"

    def _init_(
        self,
        message: str,
        *,
        cause: Exception | None = None,
    ) -> None:
        super()._init_(message)
        self.cause = cause

    @property
    def user_message(self) -> str:
        """
        Safe message that can be returned to APIs/UI.
        """
        return str(self.args[0])

    def to_dict(self) -> dict[str, Any]:
        """
        Structured error payload for logs/API responses.
        """
        return {
            "error_code": self.error_code,
            "message": self.user_message,
        }

    def _str_(self) -> str:
        return self.user_message

    def _repr_(self) -> str:
        return (
            f"{self._class.name_}("
            f"error_code='{self.error_code}', "
            f"message='{self.user_message}')"
        )


class DatabricksAuthError(DatabricksBaseError):
    """
    Authentication or authorization failure.
    """

    error_code = "DATABRICKS_AUTH_ERROR"


class DatabricksConnectionError(DatabricksBaseError):
    """
    Network/connectivity failure.
    """

    error_code = "DATABRICKS_CONNECTION_ERROR"


class DatabricksCatalogError(DatabricksBaseError):
    """
    Catalog/schema/table discovery failure.
    """

    error_code = "DATABRICKS_CATALOG_ERROR"


class DatabricksPermissionError(DatabricksBaseError):
    """
    Permission denied for catalog/schema/table access.
    """

    error_code = "DATABRICKS_PERMISSION_ERROR"


class DatabricksQueryError(DatabricksBaseError):
    """
    SQL execution failure.

    IMPORTANT:
    Full SQL should never be returned to users.
    SQL is retained only for internal debugging.
    """

    error_code = "DATABRICKS_QUERY_ERROR"

    def _init_(
        self,
        message: str,
        *,
        sql: str | None = None,
        cause: Exception | None = None,
    ) -> None:
        super()._init_(message, cause=cause)
        self.sql = sql

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()

        if self.sql:
            payload["has_sql"] = True

        return payload


class DatabricksSchemaError(DatabricksBaseError):
    """
    Schema crawling, fingerprinting,
    embedding generation, or metadata sync failure.
    """

    error_code = "DATABRICKS_SCHEMA_ERROR"


class DatabricksConfigError(DatabricksBaseError):
    """
    Invalid or missing Databricks configuration.
    """

    error_code = "DATABRICKS_CONFIG_ERROR"