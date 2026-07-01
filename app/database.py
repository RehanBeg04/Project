import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase
from sqlalchemy.pool import NullPool

from app.config import get_settings

logger = logging.getLogger(_name_)
settings = get_settings()


class Base(DeclarativeBase):
    pass


def _build_engine() -> AsyncEngine:
    pool_kwargs = {}

    if settings.ENV == "test":
        pool_kwargs["poolclass"] = NullPool
    else:
        pool_kwargs.update({
            "pool_size":     settings.POSTGRES_POOL_SIZE,
            "max_overflow":  settings.POSTGRES_MAX_OVERFLOW,
            "pool_timeout":  settings.POSTGRES_POOL_TIMEOUT,
            "pool_pre_ping": True,
            "pool_recycle":  3600,
        })

    return create_async_engine(
        settings.database_url,
        echo=settings.DEBUG,
        future=True,
        **pool_kwargs,
    )


engine: AsyncEngine = _build_engine()

AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
    autocommit=False,
    autoflush=False,
)


async def enable_pgvector(session: AsyncSession) -> None:
    try:
        await session.execute(
            text("CREATE EXTENSION IF NOT EXISTS vector")
        )
        await session.commit()

        result = await session.execute(
            text(
                "SELECT extname FROM pg_extension "
                "WHERE extname = 'vector'"
            )
        )
        row = result.fetchone()
        if not row:
            raise RuntimeError(
                "pgvector extension failed to install. "
                "Use pgvector/pgvector Docker image."
            )
        logger.info("database | pgvector extension verified")

    except Exception as e:
        await session.rollback()
        logger.error(
            "database | pgvector setup failed",
            extra={"error": str(e)},
        )
        raise


async def create_tables() -> None:
    from app.models import (  # noqa: F401
        connector,
        context_file,
        knowledge_embedding,
        knowledge_source,
        message,
        schema_embedding,
        schema_fingerprint,
        session,
        token_log,
        user,
    )
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    logger.info("database | All tables created")


async def drop_tables() -> None:
    if settings.ENV == "prod":
        raise RuntimeError(
            "drop_tables() cannot be called in production"
        )
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    logger.info("database | All tables dropped")


async def get_db() -> AsyncGenerator[AsyncSession, None]:
    async with AsyncSessionLocal() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()


@asynccontextmanager
async def get_db_context() -> AsyncGenerator[AsyncSession, None]:
    async with AsyncSessionLocal() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()


async def check_db_health() -> dict:
    try:
        async with AsyncSessionLocal() as session:
            await session.execute(text("SELECT 1"))
        return {
            "status":   "healthy",
            "database": settings.POSTGRES_DB,
        }
    except Exception as e:
        logger.error(
            "database | Health check failed",
            extra={"error": str(e)},
        )
        return {"status": "unhealthy", "error": str(e)}