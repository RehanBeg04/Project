"""
search_schema — semantic search over schema embeddings.
Finds which tables are relevant to a query.
Used by LLM to understand available data before generating SQL.

Uses:
→ vector/schema_store.py  pgvector cosine similarity
→ vector/embedder.py      OpenAI text-embedding-3-small
"""

import logging
import uuid
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from app.vector.schema_store import get_schema_store
from app.config import get_settings

logger   = logging.getLogger(__name__)
settings = get_settings()


async def search_schema(
    db: AsyncSession,
    arguments: dict[str, Any],
    user_context: dict[str, Any],
) -> dict[str, Any]:
    """
    Semantic search over schema embeddings.

    Returns top N most relevant tables for the query
    with similarity scores and prompt text.

    The LLM uses the prompt_text (CREATE TABLE format)
    to understand table structure before writing SQL.
    """
    query        = arguments.get("query", "").strip()
    connector_id = arguments.get("connector_id", "").strip()
    limit        = int(arguments.get("limit", settings.VECTOR_SEARCH_LIMIT))

    if not query:
        raise ValueError("query is required")
    if not connector_id:
        raise ValueError("connector_id is required")

    store = get_schema_store()

    try:
        conn_uuid = uuid.UUID(connector_id)
    except ValueError:
        raise ValueError(
            f"Invalid connector_id format: {connector_id}"
        )

    results = await store.search_schemas(
        db=db,
        query_text=query,
        connector_id=conn_uuid,
        limit=limit,
    )

    logger.info(
        "mcp.search_schema | Complete",
        extra={
            "query":        query[:100],
            "results":      len(results),
            "connector_id": connector_id,
        },
    )

    return {
        "results": [
            {
                "full_name":        r.full_name,
                "similarity_score": round(r.similarity_score, 4),
                "table_type":       r.table_type,
                "prompt_text":      r.prompt_text,
                "column_names":     r.column_names,
            }
            for r in results
        ],
        "total":        len(results),
        "connector_id": connector_id,
        "query":        query,
    }