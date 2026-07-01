"""
get_token_budget — checks remaining token budget.
Called before expensive LLM operations.

Uses:
→ core/context_manager.py  Redis token tracking
"""

import logging
from typing import Any

from app.core.context_manager import get_context_manager

logger = logging.getLogger(__name__)


async def get_token_budget(
    arguments: dict[str, Any],
    user_context: dict[str, Any],
) -> dict[str, Any]:
    """
    Check token budget for current user session.

    Returns:
    → used: tokens used this session
    → budget: total allowed tokens
    → remaining: tokens left
    → pct_used: percentage consumed
    → alert: true if over 90%
    → hard_stop: true if at 100%
    """
    session_id = arguments.get("session_id", "")
    user_id    = user_context["user_id"]

    ctx_mgr = get_context_manager()
    budget  = await ctx_mgr.track_tokens(
        user_id=user_id,
        session_id=session_id,
        tokens=0,
        cost=0.0,
    )

    return {
        "user_id":    user_id,
        "session_id": session_id,
        "used":       budget.get("used", 0),
        "budget":     budget.get("budget", 100000),
        "remaining":  budget.get("remaining", 100000),
        "pct_used":   round(budget.get("pct_used", 0.0) * 100, 2),
        "cost_usd":   round(budget.get("cost_usd", 0.0), 4),
        "alert":      budget.get("alert", False),
        "hard_stop":  budget.get("hard_stop", False),
    }