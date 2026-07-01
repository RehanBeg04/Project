from fastapi import APIRouter
from app.api.v1.query import router as query_router
from app.api.v1.connectors import router as connectors_router

router = APIRouter()
router.include_router(query_router, prefix="/query", tags=["query"])
router.include_router(connectors_router, prefix="/connectors", tags=["connectors"])
from functools import lru_cache
from typing import Literal
from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings


class Settings(BaseSettings):

    # Application
    APP_NAME: str = "context-os"
    APP_VERSION: str = "1.0.0"
    ENV: Literal["dev", "staging", "prod"] = "dev"
    DEBUG: bool = False
    SECRET_KEY: str = Field(..., min_length=32)

    # FastAPI
    API_HOST: str = "0.0.0.0"
    API_PORT: int = 8000
    API_PREFIX: str = "/api/v1"
    ALLOWED_ORIGINS: list[str] = ["http://localhost:3000"]

    # PostgreSQL
    POSTGRES_HOST: str = "localhost"
    POSTGRES_PORT: int = 5432
    POSTGRES_DB: str = "context_os"
    POSTGRES_USER: str = "context_os_user"
    POSTGRES_PASSWORD: str = Field(...)
    POSTGRES_POOL_SIZE: int = 10
    POSTGRES_MAX_OVERFLOW: int = 20
    POSTGRES_POOL_TIMEOUT: int = 30

    @property
    def database_url(self) -> str:
        return (
            f"postgresql+asyncpg://{self.POSTGRES_USER}:"
            f"{self.POSTGRES_PASSWORD}@{self.POSTGRES_HOST}:"
            f"{self.POSTGRES_PORT}/{self.POSTGRES_DB}"
        )

    @property
    def database_url_sync(self) -> str:
        return (
            f"postgresql+psycopg2://{self.POSTGRES_USER}:"
            f"{self.POSTGRES_PASSWORD}@{self.POSTGRES_HOST}:"
            f"{self.POSTGRES_PORT}/{self.POSTGRES_DB}"
        )

    # Redis
    REDIS_HOST: str = "localhost"
    REDIS_PORT: int = 6379
    REDIS_PASSWORD: str = ""
    REDIS_DB: int = 0
    REDIS_SESSION_TTL: int = 14400
    REDIS_SCHEMA_CACHE_TTL: int = 1800

    @property
    def redis_url(self) -> str:
        if self.REDIS_PASSWORD:
            return f"redis://:{self.REDIS_PASSWORD}@{self.REDIS_HOST}:{self.REDIS_PORT}/{self.REDIS_DB}"
        return f"redis://{self.REDIS_HOST}:{self.REDIS_PORT}/{self.REDIS_DB}"

    # Anthropic
    ANTHROPIC_API_KEY: str = Field(...)
    ANTHROPIC_MODEL: str = "claude-sonnet-4-6"
    ANTHROPIC_MAX_TOKENS: int = 4096
    ANTHROPIC_TIMEOUT: int = 60

    # OpenAI
    OPENAI_API_KEY: str = Field(...)
    OPENAI_EMBEDDING_MODEL: str = "text-embedding-3-small"
    OPENAI_EMBEDDING_DIMENSIONS: int = 1536
    OPENAI_EMBEDDING_BATCH_SIZE: int = 100

    # pgvector
    VECTOR_SEARCH_LIMIT: int = 5

    # JWT
    JWT_SECRET_KEY: str = Field(..., min_length=32)
    JWT_ALGORITHM: str = "HS256"
    JWT_ACCESS_TOKEN_EXPIRE_MINUTES: int = 30
    JWT_REFRESH_TOKEN_EXPIRE_DAYS: int = 7

    # Encryption
    ENCRYPTION_KEY: str = Field(...)

    # Databricks
    DATABRICKS_HOST: str = ""
    DATABRICKS_HTTP_PATH: str = ""
    DATABRICKS_CATALOG: str = ""
    DATABRICKS_SCHEMA: str = ""
    DATABRICKS_PAT_TOKEN: str = ""
    DATABRICKS_SP_CLIENT_ID: str = ""
    DATABRICKS_SP_CLIENT_SECRET: str = ""
    DATABRICKS_SP_TENANT_ID: str = ""
    DATABRICKS_ACCOUNT_ID: str = ""
    DATABRICKS_QUERY_TIMEOUT: int = 300
    DATABRICKS_MAX_ROWS: int = 10000
    DATABRICKS_SCHEMA_CACHE_TTL: int = 1800
    DATABRICKS_CRAWL_BATCH_SIZE: int = 50
    DATABRICKS_POOL_SIZE: int = 5
    DATABRICKS_EXCLUDED_CATALOGS: list[str] = [
        "system", "__databricks_internal", "samples"
    ]
    DATABRICKS_EXCLUDED_SCHEMAS: list[str] = [
        "information_schema"
    ]

    # Agents
    SENTINEL_ENABLED: bool = True
    SENTINEL_INTERVAL_MINUTES: int = 30
    HARVESTER_ENABLED: bool = True
    CONTEXT_COMPILER_TRIGGER_EVERY_N_TURNS: int = 5

    # Token Watchdog
    TOKEN_BUDGET_DEFAULT: int = 100000
    TOKEN_ALERT_THRESHOLD: float = 0.9
    TOKEN_HARD_STOP: bool = True

    # Pipeline
    PIPELINE_MAX_RETRIES: int = 2
    QUERY_CACHE_ENABLED: bool = True
    QUERY_CACHE_TTL: int = 300
    MAX_RESULT_ROWS_TO_LLM: int = 50
    MAX_RESULT_ROWS_TO_FRONTEND: int = 100

    # Logging
    LOG_LEVEL: str = "INFO"
    LOG_FORMAT: Literal["json", "console"] = "console"

    # OpenTelemetry
    OTEL_ENABLED: bool = False
    OTEL_ENDPOINT: str = "http://localhost:4317"
    OTEL_SERVICE_NAME: str = "context-os-backend"

    @field_validator("ALLOWED_ORIGINS", mode="before")
    @classmethod
    def parse_origins(cls, v):
        if isinstance(v, str):
            return [o.strip() for o in v.split(",")]
        return v

    @field_validator("DATABRICKS_EXCLUDED_CATALOGS", mode="before")
    @classmethod
    def parse_excluded_catalogs(cls, v):
        if isinstance(v, str):
            return [c.strip() for c in v.split(",")]
        return v

    @field_validator("DATABRICKS_EXCLUDED_SCHEMAS", mode="before")
    @classmethod
    def parse_excluded_schemas(cls, v):
        if isinstance(v, str):
            return [s.strip() for s in v.split(",")]
        return v

    @model_validator(mode="after")
    def validate_prod_settings(self) -> "Settings":
        if self.ENV == "prod":
            if self.DEBUG:
                raise ValueError("DEBUG must be False in production")
        return self

    model_config = {
        "env_file": ".env",
        "env_file_encoding": "utf-8",
        "case_sensitive": True,
        "extra": "ignore",
    }


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()