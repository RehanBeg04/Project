"""
Shared FastAPI dependencies.
"""

from fastapi import Header, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db as _get_db


async def get_db():
    async for db in _get_db():
        yield db


async def get_current_user_id(
    x_user_id: str = Header(default="dev-user-001"),
) -> str:
    """
    Simple user ID extraction.
    In production: verify JWT and extract user_id.
    For now: read from X-User-Id header.
    """
    return x_user_id