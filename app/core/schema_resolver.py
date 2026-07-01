"""
Schema Resolver — finds relevant tables for a user query.

Embeds the query → searches pgvector schema_embeddings
→ returns top N tables with their prompt_text for LLM.

Also includes tables already active in session
for foreign key continuity.
"""

import logging
import uuid

from sqlalchemy.ext.asyncio import AsyncSession

from app.config import get_settings
from app.vector.schema_store import get_schema_store, SchemaSearchResult

logger = logging.getLogger(_name_)
settings = get_settings()


class SchemaResolver:
    """
    Finds semantically relevant tables for a user query.

    Called at Step 3 of pipeline on every user query.
    Returns schema context string injected into LLM prompt.
    """

    def _init_(self):
        self._store = get_schema_store()

    async def resolve(
        self,
        db: AsyncSession,
        query: str,
        connector_id: uuid.UUID,
        active_tables: list[str] | None = None,
        limit: int | None = None,
    ) -> tuple[str, list[str]]:
        """
        Find relevant tables and return schema context.

        Returns:
        → schema_context: CREATE TABLE text for LLM
        → table_names: list of full_names used

        Active tables always included regardless of score
        (foreign key continuity across turns).
        """
        limit = limit or settings.VECTOR_SEARCH_LIMIT

        # Search pgvector
        results: list[SchemaSearchResult] = (
            await self._store.search_schemas(
                db=db,
                query_text=query,
                connector_id=connector_id,
                limit=limit,
            )
        )

        # Always include active session tables
        active_set  = set(active_tables or [])
        result_set  = {r.full_name for r in results}
        missing     = active_set - result_set

        # If active tables not in top results — fetch them
        if missing:
            for table_name in missing:
                extra = await self._store.get_by_full_name(
                    db=db,
                    connector_id=connector_id,
                    full_name=table_name,
                )
                if extra:
                    results.append(extra)

        if not results:
            logger.warning(
                "schema_resolver | No relevant tables found",
                extra={"query": query[:100]},
            )
            return "", []

        # Build schema context string
        context_parts = []
        table_names   = []

        for result in results:
            context_parts.append(result.prompt_text)
            table_names.append(result.full_name)

        schema_context = "\n\n".join(context_parts)

        logger.info(
            "schema_resolver | Tables resolved",
            extra={
                "query":       query[:100],
                "tables_found": len(results),
                "top_score":   results[0].similarity_score,
                "tables":      table_names,
            },
        )

        return schema_context, table_names


# Singleton
_resolver: SchemaResolver | None = None


def get_schema_resolver() -> SchemaResolver:
    global _resolver
    if _resolver is None:
        _resolver = SchemaResolver()
    return _resolver