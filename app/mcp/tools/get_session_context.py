"""
get_session_context — loads current session state.
Used by LLM to understand conversation history
and active filters before generating SQL.

Uses:
→ core/context_manager.py  Redis session reads
"""

import logging
from typing import Any

from app.core.context_manager import get_context_manager

logger = logging.getLogger(__name__)


async def get_session_context(
    arguments: dict[str, Any],
    user_context: dict[str, Any],
) -> dict[str, Any]:
    """
    Load session state from Redis.

    Returns:
    → active_tables: tables used in this session
    → filters: current filters (year, region etc)
    → last_intent: what user was analysing
    → turn_count: how many turns so far
    → token_count: tokens used this session
    → recent_turns: last 5 conversation turns
    """
    session_id = arguments.get("session_id", "")
    if not session_id:
        raise ValueError("session_id is required")

    ctx_mgr = get_context_manager()
    state   = await ctx_mgr.get_state(session_id)
    turns   = await ctx_mgr.get_recent_turns(session_id, n=5)

    if not state:
        return {
            "session_id":    session_id,
            "active_tables": [],
            "filters":       {},
            "last_intent":   "",
            "turn_count":    0,
            "token_count":   0,
            "recent_turns":  [],
            "exists":        False,
        }

    return {
        "session_id":    session_id,
        "active_tables": state.get("active_tables", []),
        "filters":       state.get("filters", {}),
        "last_intent":   state.get("last_intent", ""),
        "turn_count":    state.get("turn_count", 0),
        "token_count":   state.get("token_count", 0),
        "recent_turns":  turns,
        "connector_id":  state.get("connector_id", ""),
        "exists":        True,
    }