"""
KnowledgeVectorStore — pgvector operations for knowledge embeddings.

Handles:
- Upsert chunk vectors (harvest + re-harvest)
- Search by semantic similarity (knowledge resolver)
- Delete by source (source removal)
- Delete by document (document deleted from source)

Used by:
- agents/knowledge_harvester.py → ingest documents
- core/knowledge_resolver.py → query time search
"""

import json
import logging
import uuid
from datetime import datetime

from sqlalchemy import delete, select, text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.dialects.postgresql import insert

from app.config import get_settings
from app.models.knowledge_embedding import KnowledgeEmbedding
from app.vector.embedder import get_embedder

logger = logging.getLogger(_name_)
settings = get_settings()


class KnowledgeSearchResult:
    """One result from semantic knowledge search."""

    def _init_(
        self,
        content: str,
        document_name: str,
        source_id: str,
        similarity_score: float,
        chunk_index: int,
    ):
        self.content          = content
        self.document_name    = document_name
        self.source_id        = source_id
        self.similarity_score = similarity_score
        self.chunk_index      = chunk_index


class KnowledgeVectorStore:
    """
    pgvector operations for knowledge embeddings.
    Same pattern as SchemaVectorStore — session passed in, not owned.
    """

    def _init_(self):
        self._embedder = get_embedder()
        self._limit    = settings.VECTOR_SEARCH_LIMIT

    async def upsert_chunk(
        self,
        db: AsyncSession,
        source_id: uuid.UUID,
        document_name: str,
        document_path: str,
        chunk_index: int,
        content: str,
        chunk_hash: str,
    ) -> None:
        """
        Insert or update a knowledge chunk vector.
        Called by knowledge_harvester.py.
        """
        vector = await self._embedder.embed_text(content)

        stmt = insert(KnowledgeEmbedding).values(
            id=uuid.uuid4(),
            source_id=source_id,
            document_name=document_name,
            document_path=document_path,
            chunk_index=chunk_index,
            content=content,
            chunk_hash=chunk_hash,
            embedding=vector,
            updated_at=datetime.utcnow(),
        ).on_conflict_do_update(
            index_elements=["source_id", "document_path", "chunk_index"],
            set_={
                "content":    content,
                "chunk_hash": chunk_hash,
                "embedding":  vector,
                "updated_at": datetime.utcnow(),
            },
        )

        await db.execute(stmt)
        logger.debug(
            "knowledge_store | Chunk upserted",
            extra={
                "document": document_name,
                "chunk":    chunk_index,
                "source":   str(source_id),
            },
        )

    async def search_knowledge(
        self,
        db: AsyncSession,
        query_text: str,
        org_id: uuid.UUID | None = None,
        limit: int | None = None,
    ) -> list[KnowledgeSearchResult]:
        """
        Find most relevant knowledge chunks for a user query.

        Called by core/knowledge_resolver.py.

        Example:
        query = "what does revenue mean in our company"
        returns:
            "Revenue = gross sales minus returns..." (score: 0.91)
            "Q1 fiscal year definition..."           (score: 0.84)
        """
        limit = limit or self._limit
        query_vector = await self._embedder.embed_text(query_text)
        vector_str = f"[{','.join(str(v) for v in query_vector)}]"

        sql = text("""
            SELECT
                ke.content,
                ke.document_name,
                ke.source_id::text,
                ke.chunk_index,
                1 - (ke.embedding <=> :query_vector::vector) AS similarity_score
            FROM knowledge_embeddings ke
            ORDER BY ke.embedding <=> :query_vector::vector
            LIMIT :limit
        """)

        result = await db.execute(
            sql,
            {
                "query_vector": vector_str,
                "limit":        limit,
            },
        )

        rows = result.fetchall()

        search_results = [
            KnowledgeSearchResult(
                content=row.content,
                document_name=row.document_name,
                source_id=row.source_id,
                similarity_score=float(row.similarity_score),
                chunk_index=row.chunk_index,
            )
            for row in rows
        ]

        logger.info(
            "knowledge_store | Knowledge search complete",
            extra={
                "results":   len(search_results),
                "top_score": search_results[0].similarity_score if search_results else 0,
            },
        )

        return search_results

    async def delete_by_document(
        self,
        db: AsyncSession,
        source_id: uuid.UUID,
        document_path: str,
    ) -> None:
        """Delete all chunks for a specific document."""
        await db.execute(
            delete(KnowledgeEmbedding).where(
                KnowledgeEmbedding.source_id == source_id,
                KnowledgeEmbedding.document_path == document_path,
            )
        )
        logger.info(
            "knowledge_store | Document chunks deleted",
            extra={"document_path": document_path},
        )

    async def delete_by_source(
        self,
        db: AsyncSession,
        source_id: uuid.UUID,
    ) -> None:
        """Delete all chunks for a knowledge source."""
        result = await db.execute(
            delete(KnowledgeEmbedding).where(
                KnowledgeEmbedding.source_id == source_id,
            )
        )
        logger.info(
            "knowledge_store | Source chunks deleted",
            extra={
                "source_id":   str(source_id),
                "rows_deleted": result.rowcount,
            },
        )


# ── Singleton ─────────────────────────────────────────────────────────────────

_knowledge_store: KnowledgeVectorStore | None = None


def get_knowledge_store() -> KnowledgeVectorStore:
    global _knowledge_store
    if _knowledge_store is None:
        _knowledge_store = KnowledgeVectorStore()
    return _knowledge_store