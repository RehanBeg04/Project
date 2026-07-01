"""
retrieve_md — most important MCP tool.
Returns schema MD files + knowledge context
for a user query so the LLM can generate correct SQL.

Uses:
→ core/intent_extractor.py   extract intent from query
→ vector/schema_store.py     pgvector semantic search
→ vector/knowledge_store.py  knowledge semantic search
→ knowledge_graph/graph.py   relationship traversal
→ context_docs/schema/       MD files on disk
→ core/context_manager.py    session state from Redis
"""

import logging
import uuid
from pathlib import Path
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.core.context_manager import get_context_manager
from app.core.llm import get_llm_client
from app.vector.schema_store import get_schema_store
from app.vector.knowledge_store import get_knowledge_store

logger   = logging.getLogger(__name__)
settings = get_settings()

SCHEMA_DOCS = Path("context_docs/schema")
SESSION_DOCS = Path("context_docs/sessions")


async def retrieve_md(
    db: AsyncSession,
    arguments: dict[str, Any],
    user_context: dict[str, Any],
) -> dict[str, Any]:
    """
    Retrieve relevant MD context for a user query.

    Flow:
    1. Load session from Redis
    2. Extract intent using Haiku model
    3. Search pgvector for relevant tables
    4. Search knowledge graph for relationships
    5. Load MD files from disk
    6. Search knowledge vectors for business context
    7. Build and return combined context string

    The LLM uses this context to generate correct SQL.
    """
    query        = arguments.get("query", "").strip()
    session_id   = arguments.get("session_id", "")
    connector_id = arguments.get("connector_id", "")

    if not query:
        raise ValueError("query is required")
    if not session_id:
        raise ValueError("session_id is required")

    user_id = user_context["user_id"]
    org_id  = user_context["org_id"]

    logger.info(
        "mcp.retrieve_md | Starting",
        extra={
            "user_id":    user_id,
            "session_id": session_id,
            "query":      query[:100],
        },
    )

    ctx_mgr  = get_context_manager()
    llm      = get_llm_client()
    sch_store = get_schema_store()
    kn_store  = get_knowledge_store()

    # Step 1 — Load or create session
    state = await ctx_mgr.get_state(session_id)
    if not state:
        state = await ctx_mgr.init_session(
            session_id=session_id,
            user_id=user_id,
            connector_id=connector_id,
        )

    resolved_connector = (
        connector_id
        or state.get("connector_id", "")
    )

    # Step 2 — Extract intent
    intent = None
    try:
        intent = await llm.extract_intent(
            query=query,
            session_context=state,
        )
    except Exception as e:
        logger.warning(f"mcp.retrieve_md | Intent failed: {e}")

    # Step 3 — Search schema pgvector
    schema_sections = []
    tables_found    = []

    if resolved_connector:
        try:
            conn_uuid = uuid.UUID(resolved_connector)
            results   = await sch_store.search_schemas(
                db=db,
                query_text=query,
                connector_id=conn_uuid,
                limit=settings.VECTOR_SEARCH_LIMIT,
            )

            for r in results:
                md = _load_schema_md(r.full_name)
                schema_sections.append(md or r.prompt_text)
                tables_found.append(r.full_name)

            # Always include active session tables
            for t in state.get("active_tables", []):
                if t not in tables_found:
                    extra = await sch_store.get_by_full_name(
                        db=db,
                        connector_id=conn_uuid,
                        full_name=t,
                    )
                    if extra:
                        schema_sections.append(extra.prompt_text)
                        tables_found.append(t)

        except Exception as e:
            logger.warning(
                f"mcp.retrieve_md | Schema search failed: {e}"
            )

    # Step 4 — Search knowledge graph
    graph_context = ""
    try:
        from app.knowledge_graph.graph import get_knowledge_graph
        graph   = get_knowledge_graph()
        g_nodes = graph.search(
            entities=intent.metrics if intent else [],
            filters=intent.filters if intent else {},
        )
        if g_nodes:
            graph_context = "\n".join([
                f"- {n}" for n in g_nodes[:5]
            ])
    except Exception as e:
        logger.warning(
            f"mcp.retrieve_md | Graph search failed: {e}"
        )

    # Step 5 — Search knowledge vectors
    knowledge_sections = []
    try:
        k_results = await kn_store.search_knowledge(
            db=db,
            query_text=query,
            limit=3,
        )
        knowledge_sections = [r.content for r in k_results]
    except Exception as e:
        logger.warning(
            f"mcp.retrieve_md | Knowledge search failed: {e}"
        )

    # Step 6 — Load session MD if exists
    session_context = await ctx_mgr.build_llm_context(session_id)

    # Step 7 — Build final context string
    parts = []

    if schema_sections:
        parts.append(
            "## Schema Context\n\n"
            + "\n\n---\n\n".join(schema_sections)
        )

    if graph_context:
        parts.append(
            f"## Related Concepts (Knowledge Graph)\n\n"
            f"{graph_context}"
        )

    if knowledge_sections:
        parts.append(
            "## Business Knowledge\n\n"
            + "\n\n".join(knowledge_sections)
        )

    if session_context:
        parts.append(
            f"## Session Context\n\n{session_context}"
        )

    context_string = "\n\n".join(parts)

    logger.info(
        "mcp.retrieve_md | Complete",
        extra={
            "tables":    len(tables_found),
            "knowledge": len(knowledge_sections),
            "tokens_est": len(context_string) // 4,
        },
    )

    return {
        "context_string":    context_string,
        "tables_identified": tables_found,
        "intent": {
            "metrics":     intent.metrics if intent else [],
            "filters":     intent.filters if intent else {},
            "time_period": intent.time_period if intent else "",
            "confidence":  intent.confidence if intent else 0.0,
        },
        "session_id":      session_id,
        "connector_id":    resolved_connector,
        "token_estimate":  len(context_string) // 4,
    }


def _load_schema_md(full_name: str) -> str | None:
    """Load schema MD file from disk by table full_name."""
    filename = (
        "databricks_"
        + full_name.replace(".", "_")
        + ".md"
    )
    path = SCHEMA_DOCS / filename
    return path.read_text(encoding="utf-8") if path.exists() else None