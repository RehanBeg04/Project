"""
Redis-based rate limiting for MCP tools.
Sliding window per user per tool per minute.
"""

import logging
import time

import redis.asyncio as aioredis

from app.config import get_settings

logger   = logging.getLogger(__name__)
settings = get_settings()

# Requests per minute per user per tool
LIMITS: dict[str, int] = {
    "retrieve_md":         30,
    "execute_sql":         10,
    "validate_sql":        60,
    "search_schema":       60,
    "search_graph":        60,
    "get_session_context": 120,
    "update_session":      120,
    "get_token_budget":    120,
    "trigger_crawl":       2,
    "refresh_graph":       5,
}

DEFAULT_LIMIT = 60

_redis: aioredis.Redis | None = None


def _get_redis() -> aioredis.Redis:
    global _redis
    if _redis is None:
        _redis = aioredis.from_url(
            settings.redis_url,
            decode_responses=True,
        )
    return _redis


async def check_rate_limit(
    user_id: str,
    tool_name: str,
) -> None:
    """
    Check rate limit. Raises ValueError if exceeded.
    Uses 60-second sliding window.
    """
    limit  = LIMITS.get(tool_name, DEFAULT_LIMIT)
    window = 60
    now    = int(time.time())
    key    = f"mcp:rate:{user_id}:{tool_name}:{now // window}"

    redis = _get_redis()
    pipe  = redis.pipeline()
    pipe.incr(key)
    pipe.expire(key, window * 2)
    results = await pipe.execute()
    count   = results[0]

    if count > limit:
        retry_after = window - (now % window)
        logger.warning(
            "mcp.rate | Limit exceeded",
            extra={
                "user_id": user_id,
                "tool":    tool_name,
                "count":   count,
                "limit":   limit,
            },
        )
        raise ValueError(
            f"Rate limit exceeded for '{tool_name}'. "
            f"Limit: {limit} calls/minute. "
            f"Retry after {retry_after} seconds."
        )