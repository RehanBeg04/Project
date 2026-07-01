"""
FastAPI application entry point.

Startup sequence:
1. Setup logging (first — everything after gets logs)
2. Enable pgvector extension
3. Load connector registry from DB
4. Start APScheduler (agents — later phase)

Shutdown:
1. Close all connectors
2. Flush logs
"""

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.config import get_settings
from app.database import enable_pgvector, get_db_context


logger = logging.getLogger(__name__)
settings = get_settings()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Startup and shutdown logic."""

    # 1. Logging first — always
  
    logger.info(
        "context_os | Starting up",
        extra={
            "env":     settings.ENV,
            "version": settings.APP_VERSION,
        },
    )

    # 2. Enable pgvector
    async with get_db_context() as db:
        await enable_pgvector(db)
    logger.info("context_os | pgvector enabled")

    # 3. Ready
    logger.info("context_os | Startup complete")

    yield

    # Shutdown
    logger.info("context_os | Shutting down")


# ── App ───────────────────────────────────────────────────────

app = FastAPI(
    title="Context OS",
    version=settings.APP_VERSION,
    docs_url="/docs" if settings.DEBUG else None,
    redoc_url=None,
    lifespan=lifespan,
)

# CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.ALLOWED_ORIGINS,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ── Routes ────────────────────────────────────────────────────

from app.api.v1 import router as v1_router
app.include_router(v1_router, prefix=settings.API_PREFIX)


@app.get("/health")
async def health():
    from app.database import check_db_health
    db_health = await check_db_health()
    return {
        "status":  "healthy",
        "version": settings.APP_VERSION,
        "env":     settings.ENV,
        "db":      db_health,
    }