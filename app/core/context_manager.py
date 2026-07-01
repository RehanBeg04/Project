"""
Context Manager — Redis two-tier session memory.

Tier 1 (Redis):  active session state, last 20 turns
Tier 2 (Postgres): permanent message history

Every query reads from Redis (fast).
Every query writes to both (consistent).
"""

import json
import logging
from datetime import datetime

import redis.asyncio as aioredis

from app.config import get_settings

logger = logging.getLogger(__name__)
settings = get_settings()

# Key patterns
SESSION_STATE_KEY = "session:{session_id}:state"
SESSION_TURNS_KEY = "session:{session_id}:turns"
TOKEN_BUDGET_KEY  = "token_budget:{user_id}"
MAX_TURNS         = 20


class ContextManager:
    """
    Manages session context in Redis.

    Session state:
    → active_tables: tables used in this session
    → filters: current filters (year, region etc)
    → last_intent: what user was doing
    → token_count: tokens used this session
    → connector_id: which data source

    Session turns:
    → Last 20 turns (rolling)
    → user + assistant messages
    → Used to build LLM context window
    """

    def _init_(self):
        self._redis = aioredis.from_url(
            settings.redis_url,
            decode_responses=True,
        )

    async def init_session(
        self,
        session_id: str,
        user_id: str,
        connector_id: str,
    ) -> dict:
        """
        Create fresh session state in Redis.
        Called when new conversation starts.
        TTL: 4 hours (auto-expires).
        """
        state = {
            "session_id":    session_id,
            "user_id":       user_id,
            "connector_id":  connector_id,
            "active_tables": [],
            "filters":       {},
            "last_intent":   "",
            "token_count":   0,
            "cost_usd":      0.0,
            "turn_count":    0,
            "created_at":    datetime.utcnow().isoformat(),
        }

        state_key = SESSION_STATE_KEY.format(
            session_id=session_id
        )
        await self._redis.setex(
            state_key,
            settings.REDIS_SESSION_TTL,
            json.dumps(state),
        )

        logger.info(
            "context_manager | Session initialized",
            extra={"session_id": session_id},
        )
        return state

    async def get_state(self, session_id: str) -> dict:
        """Load current session state from Redis."""
        key = SESSION_STATE_KEY.format(session_id=session_id)
        raw = await self._redis.get(key)
        if not raw:
            return {}
        return json.loads(raw)

    async def update_state(
        self,
        session_id: str,
        active_tables: list[str] | None = None,
        filters: dict | None = None,
        last_intent: str | None = None,
        token_delta: int = 0,
        cost_delta: float = 0.0,
    ) -> dict:
        """
        Update session state after each query.
        Merges — does not replace.
        """
        state = await self.get_state(session_id)
        if not state:
            return {}

        if active_tables:
            existing = set(state.get("active_tables", []))
            existing.update(active_tables)
            state["active_tables"] = list(existing)

        if filters:
            state["filters"].update(filters)

        if last_intent:
            state["last_intent"] = last_intent

        state["token_count"] += token_delta
        state["cost_usd"]    += cost_delta
        state["turn_count"]  += 1

        key = SESSION_STATE_KEY.format(session_id=session_id)
        await self._redis.setex(
            key,
            settings.REDIS_SESSION_TTL,
            json.dumps(state),
        )

        return state

    async def add_turn(
        self,
        session_id: str,
        role: str,
        content: str,
    ) -> None:
        """
        Append turn to rolling list.
        Caps at MAX_TURNS (20).
        Older turns dropped automatically.
        """
        key = SESSION_TURNS_KEY.format(session_id=session_id)
        turn = json.dumps({
            "role":    role,
            "content": content[:1000],  # cap individual turn size
        })

        pipe = self._redis.pipeline()
        pipe.rpush(key, turn)
        pipe.ltrim(key, -MAX_TURNS, -1)
        pipe.expire(key, settings.REDIS_SESSION_TTL)
        await pipe.execute()

    async def get_recent_turns(
        self,
        session_id: str,
        n: int = 10,
    ) -> list[dict]:
        """Get last N turns for LLM context window."""
        key = SESSION_TURNS_KEY.format(session_id=session_id)
        raw_turns = await self._redis.lrange(key, -n, -1)
        return [json.loads(t) for t in raw_turns]

    async def build_llm_context(
        self,
        session_id: str,
    ) -> str:
        """
        Build compact context string for LLM.
        Includes: active filters, tables, recent turns.
        """
        state = await self.get_state(session_id)
        turns = await self.get_recent_turns(session_id, n=5)

        lines = []

        if state.get("active_tables"):
            lines.append(
                f"Active tables: "
                f"{', '.join(state['active_tables'])}"
            )

        if state.get("filters"):
            lines.append(
                f"Current filters: "
                f"{json.dumps(state['filters'])}"
            )

        if state.get("last_intent"):
            lines.append(
                f"Last query was about: {state['last_intent']}"
            )

        if turns:
            lines.append("\nRecent conversation:")
            for turn in turns[-3:]:
                role    = turn["role"].upper()
                content = turn["content"][:200]
                lines.append(f"{role}: {content}")

        return "\n".join(lines)

    async def track_tokens(
        self,
        user_id: str,
        session_id: str,
        tokens: int,
        cost: float,
    ) -> dict:
        """
        Update token budget in Redis.
        Returns current budget status.
        """
        key = TOKEN_BUDGET_KEY.format(user_id=user_id)
        raw = await self._redis.get(key)

        if raw:
            budget = json.loads(raw)
        else:
            budget = {
                "user_id":    user_id,
                "budget":     settings.TOKEN_BUDGET_DEFAULT,
                "used":       0,
                "cost_usd":   0.0,
                "alert_sent": False,
            }

        budget["used"]     += tokens
        budget["cost_usd"] += cost

        await self._redis.setex(
            key,
            settings.REDIS_SESSION_TTL,
            json.dumps(budget),
        )

        pct_used = budget["used"] / budget["budget"]

        return {
            "used":        budget["used"],
            "budget":      budget["budget"],
            "remaining":   budget["budget"] - budget["used"],
            "pct_used":    pct_used,
            "cost_usd":    budget["cost_usd"],
            "alert":       pct_used >= settings.TOKEN_ALERT_THRESHOLD,
            "hard_stop":   pct_used >= 1.0,
        }

    async def delete_session(self, session_id: str) -> None:
        """Clean up session from Redis on end."""
        pipe = self._redis.pipeline()
        pipe.delete(
            SESSION_STATE_KEY.format(session_id=session_id)
        )
        pipe.delete(
            SESSION_TURNS_KEY.format(session_id=session_id)
        )
        await pipe.execute()


# Singleton
_context_manager: ContextManager | None = None


def get_context_manager() -> ContextManager:
    global _context_manager
    if _context_manager is None:
        _context_manager = ContextManager()
    return _context_manager