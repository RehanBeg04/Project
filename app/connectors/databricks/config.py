"""
Databricks connector configuration.

Single source of truth for all Databricks settings.

Responsibilities:
- Environment variable loading
- Validation
- Auth mode selection
- Safe defaults
- Startup validation
"""


from enum import Enum
from functools import lru_cache

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from app.connectors.databricks.exceptions import DatabricksConfigError


class AuthMode(str, Enum):
    PAT = "pat"
    SERVICE_PRINCIPAL = "service_principal"


class Environment(str, Enum):
    DEV = "dev"
    PROD = "prod"


class DatabricksConfig(BaseSettings):

    model_config = SettingsConfigDict(
        env_file=".env",
        extra="ignore",
        populate_by_name=True,
        case_sensitive=False,
    )


    # ------------------------------------------------------------------
    # Core Databricks
    # ------------------------------------------------------------------
    

    host: str = Field(..., alias="DATABRICKS_HOST")

    http_path: str = Field(
        ...,
        alias="DATABRICKS_HTTP_PATH",
    )

    catalog: str = Field(
        default="",
        alias="DATABRICKS_CATALOG",
    )

    schema_filter: str = Field(
        default="",
        alias="DATABRICKS_SCHEMA",
    )

    # ------------------------------------------------------------------
    # PAT Auth
    # ------------------------------------------------------------------

    pat_token: str = Field(
        default="",
        alias="DATABRICKS_PAT_TOKEN",
    )

    # ------------------------------------------------------------------
    # Service Principal Auth
    # ------------------------------------------------------------------

    sp_client_id: str = Field(
        default="",
        alias="DATABRICKS_SP_CLIENT_ID",
    )

    sp_client_secret: str = Field(
        default="",
        alias="DATABRICKS_SP_CLIENT_SECRET",
    )

    sp_tenant_id: str = Field(
        default="",
        alias="DATABRICKS_SP_TENANT_ID",
    )

    account_id: str = Field(
        default="",
        alias="DATABRICKS_ACCOUNT_ID",
    )

    # ------------------------------------------------------------------
    # Runtime
    # ------------------------------------------------------------------

    env: Environment = Field(
        default=Environment.DEV,
        alias="ENV",
    )

    query_timeout_seconds: int = Field(
        default=300,
        alias="DATABRICKS_QUERY_TIMEOUT",
    )

    max_rows_per_query: int = Field(
        default=10_000,
        alias="DATABRICKS_MAX_ROWS",
    )

    schema_cache_ttl_seconds: int = Field(
        default=1800,
        alias="DATABRICKS_SCHEMA_CACHE_TTL",
    )

    crawl_batch_size: int = Field(
        default=50,
        alias="DATABRICKS_CRAWL_BATCH_SIZE",
    )

    crawl_concurrency: int = Field(
        default=5,
        alias="DATABRICKS_CRAWL_CONCURRENCY",
    )

    crawl_timeout_seconds: int = Field(
        default=1800,
        alias="DATABRICKS_CRAWL_TIMEOUT",
    )

    connection_pool_size: int = Field(
        default=10,
        alias="DATABRICKS_POOL_SIZE",
    )
    
    
    # ------------------------------------------------------------------
    # Validators
    # ------------------------------------------------------------------

    @field_validator("host")
    @classmethod
    def validate_host(cls, value: str) -> str:
        value = value.strip()

        if not value:
            raise ValueError("DATABRICKS_HOST cannot be empty")

        if not value.startswith("https://"):
            raise ValueError(
                "DATABRICKS_HOST must start with https://"
            )

        return value.rstrip("/")

    @field_validator("http_path")
    @classmethod
    def validate_http_path(cls, value: str) -> str:
        value = value.strip()

        if not value:
            raise ValueError(
                "DATABRICKS_HTTP_PATH cannot be empty"
            )

        return value

    @field_validator(
        "query_timeout_seconds",
        "max_rows_per_query",
        "schema_cache_ttl_seconds",
        "crawl_batch_size",
        "crawl_concurrency",
        "crawl_timeout_seconds",
        "connection_pool_size",
    )
    @classmethod
    def validate_positive_numbers(cls, value: int) -> int:
        if value <= 0:
            raise ValueError(
                "Configuration values must be > 0"
            )
        return value

    @model_validator(mode="after")
    def validate_auth_requirements(self):

        if self.auth_mode == AuthMode.PAT:

            if not self.pat_token.strip():
                raise DatabricksConfigError(
                    "ENV=dev requires DATABRICKS_PAT_TOKEN"
                )

        elif self.auth_mode == AuthMode.SERVICE_PRINCIPAL:

            missing = []

            if not self.sp_client_id.strip():
                missing.append("DATABRICKS_SP_CLIENT_ID")

            if not self.sp_client_secret.strip():
                missing.append("DATABRICKS_SP_CLIENT_SECRET")

            if not self.sp_tenant_id.strip():
                missing.append("DATABRICKS_SP_TENANT_ID")

            if missing:
                raise DatabricksConfigError(
                    f"Missing required Service Principal settings: "
                    f"{', '.join(missing)}"
                )

        return self

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    @property
    def auth_mode(self) -> AuthMode:

        if self.env == Environment.PROD:
            return AuthMode.SERVICE_PRINCIPAL

        return AuthMode.PAT

    def validate_startup(self) -> None:
        """
        Explicit startup validation.
        Called from connector bootstrap.
        """
        _ = self.auth_mode

    def masked_dict(self) -> dict:

        return {
            "host": self.host,
            "http_path": self.http_path,
            "catalog": self.catalog,
            "schema_filter": self.schema_filter,
            "env": self.env.value,
            "auth_mode": self.auth_mode.value,
            "pat_token": "*"
            if self.pat_token
            else "",
            "sp_client_id": "*"
            if self.sp_client_id
            else "",
            "sp_client_secret": "*"
            if self.sp_client_secret
            else "",
            "sp_tenant_id": "*"
            if self.sp_tenant_id
            else "",
        }
    



@lru_cache(maxsize=1)
def get_databricks_config() -> DatabricksConfig:
    """
    Singleton configuration instance.

    Loaded once per process.
    """
    config = DatabricksConfig()
    config.validate_startup()
    return config