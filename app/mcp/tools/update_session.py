"""
update_session — saves turn results back to session.
Called after every successful query execution.

Uses:
→ core/context_manager.py  Redis session writes
"""

import logging
from typing import Any

from app.core.context_manager import get_context_manager

logger = logging.getLogger(__name__)


async def update_session(
    arguments: dict[str, Any],
    user_context: dict[str, Any],
) -> dict[str, Any]:
    """
    Update session state after a query turn completes.

    Merges new tables and filters into existing state.
    Appends turn to rolling turns list (capped at 20).
    Updates token count.
    """
    session_id         = arguments.get("session_id", "")
    tables_used        = arguments.get("tables_used", [])
    filters            = arguments.get("filters", {})
    user_message       = arguments.get("user_message", "")
    assistant_response = arguments.get("assistant_response", "")
    tokens_used        = int(arguments.get("tokens_used", 0))
    last_intent        = arguments.get("last_intent", "")

    if not session_id:
        raise ValueError("session_id is required")

    ctx_mgr = get_context_manager()

    updated_state = await ctx_mgr.update_state(
        session_id=session_id,
        active_tables=tables_used,
        filters=filters,
        last_intent=last_intent,
        token_delta=tokens_used,
    )

    if user_message:
        await ctx_mgr.add_turn(session_id, "user", user_message)
    if assistant_response:
        await ctx_mgr.add_turn(
            session_id, "assistant", assistant_response
        )

    budget = await ctx_mgr.track_tokens(
        user_id=user_context["user_id"],
        session_id=session_id,
        tokens=tokens_used,
        cost=tokens_used * 0.000003,
    )

    logger.info(
        "mcp.update_session | Updated",
        extra={
            "session_id":  session_id,
            "tables":      len(tables_used),
            "tokens_used": tokens_used,
        },
    )

    return {
        "session_id":    session_id,
        "active_tables": updated_state.get("active_tables", []),
        "turn_count":    updated_state.get("turn_count", 0),
        "token_count":   updated_state.get("token_count", 0),
        "budget": {
            "used":      budget.get("used", 0),
            "remaining": budget.get("remaining", 0),
            "alert":     budget.get("alert", False),
            "hard_stop": budget.get("hard_stop", False),
        },
    }