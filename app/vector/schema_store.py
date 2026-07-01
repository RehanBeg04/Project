"""
SchemaVectorStore — pgvector operations for schema embeddings.

Handles:
- Upsert table vectors (bootstrap + sentinel updates)
- Search by semantic similarity (schema resolver)
- Delete by connector (connector removal)
- Delete by table name (sentinel — table dropped)

Used by:
- catalog/embedder.py → bootstrap crawl
- agents/schema_sentinel.py → change updates
- core/schema_resolver.py → query time search
"""

import json
import logging
import uuid
from datetime import datetime

from sqlalchemy import delete, select, text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.dialects.postgresql import insert

from app.config import get_settings
from app.models.schema_embedding import SchemaEmbedding
from app.vector.embedder import get_embedder

logger = logging.getLogger(_name_)
settings = get_settings()


class SchemaSearchResult:
    """One result from semantic schema search."""

    def _init_(
        self,
        full_name: str,
        prompt_text: str,
        column_names: list[str],
        similarity_score: float,
        connector_id: str,
        table_type: str,
    ):
        self.full_name       = full_name
        self.prompt_text     = prompt_text
        self.column_names    = column_names
        self.similarity_score = similarity_score
        self.connector_id    = connector_id
        self.table_type      = table_type

class SchemaVectorStore:
    """
    pgvector operations for schema embeddings.

    All methods take db: AsyncSession as first arg.
    This makes them testable and transaction-aware.

    The session is NOT managed here — caller owns it.
    This follows FastAPI dependency injection pattern.
    """

    def _init_(self):
        self._embedder = get_embedder()
        self._dim      = settings.OPENAI_EMBEDDING_DIMENSIONS
        self._limit    = settings.VECTOR_SEARCH_LIMIT

    async def upsert_table(
        self,
        db: AsyncSession,
        connector_id: uuid.UUID,
        full_name: str,
        catalog: str,
        schema_name: str,
        table_name: str,
        table_type: str,
        prompt_text: str,
        embedding_text: str,
        column_names: list[str],
        fingerprint: str,
        crawled_at: datetime,
    ) -> None:
        """
        Insert or update a table's vector embedding.

        Called by:
        - catalog/embedder.py during bootstrap
        - schema_sentinel.py when table added/modified

        Uses PostgreSQL INSERT ... ON CONFLICT DO UPDATE
        so safe to call on existing records.
        """
        # Generate embedding
        vector = await self._embedder.embed_text(embedding_text)

        # Upsert via raw PostgreSQL ON CONFLICT
        stmt = insert(SchemaEmbedding).values(
            id=uuid.uuid4(),
            connector_id=connector_id,
            full_name=full_name,
            catalog=catalog,
            schema_name=schema_name,
            table_name=table_name,
            table_type=table_type,
            prompt_text=prompt_text,
            embedding_text=embedding_text,
            column_names=json.dumps(column_names),
            embedding=vector,
            fingerprint=fingerprint,
            crawled_at=crawled_at,
            updated_at=datetime.utcnow(),
        ).on_conflict_do_update(
            index_elements=["connector_id", "full_name"],
            set_={
                "prompt_text":     prompt_text,
                "embedding_text":  embedding_text,
                "column_names":    json.dumps(column_names),
                "embedding":       vector,
                "fingerprint":     fingerprint,
                "crawled_at":      crawled_at,
                "updated_at":      datetime.utcnow(),
            },
        )

        await db.execute(stmt)

        logger.debug(
            "schema_store | Table upserted",
            extra={"full_name": full_name, "connector_id": str(connector_id)},
        )

    async def search_schemas(
        self,
        db: AsyncSession,
        query_text: str,
        connector_id: uuid.UUID,
        limit: int | None = None,
    ) -> list[SchemaSearchResult]:
        """
        Find most semantically similar tables for a user query.

        Flow:
        1. Embed the query text
        2. Cosine similarity search against schema_embeddings
        3. Filter by connector_id
        4. Return top N results with similarity scores

        Called by core/schema_resolver.py on every user query.

        Example:
        query = "total revenue by region last quarter"
        returns:
            main.sales.orders     (score: 0.94)
            main.sales.customers  (score: 0.87)
            main.finance.invoices (score: 0.71)
        """
        limit = limit or self._limit

        # Embed the query
        query_vector = await self._embedder.embed_text(query_text)

        # pgvector cosine distance operator: <=>
        # Lower distance = more similar
        # Convert to similarity score: 1 - distance
        vector_str = f"[{','.join(str(v) for v in query_vector)}]"

        sql = text("""
            SELECT
                full_name,
                prompt_text,
                column_names,
                table_type,
                connector_id::text,
                1 - (embedding <=> :query_vector::vector) AS similarity_score
            FROM schema_embeddings
            WHERE connector_id = :connector_id
            ORDER BY embedding <=> :query_vector::vector
            LIMIT :limit
        """)

        result = await db.execute(
            sql,
            {
                "query_vector": vector_str,
                "connector_id": str(connector_id),
                "limit":        limit,
            },
        )

        rows = result.fetchall()

        search_results = []
        for row in rows:
            col_names = json.loads(row.column_names) if row.column_names else []
            search_results.append(
                SchemaSearchResult(
                    full_name=row.full_name,
                    prompt_text=row.prompt_text,
                    column_names=col_names,
                    similarity_score=float(row.similarity_score),
                    connector_id=row.connector_id,
                    table_type=row.table_type,
                )
            )

        logger.info(
            "schema_store | Search complete",
            extra={
                "query_length":   len(query_text),
                "results_found":  len(search_results),
                "top_score":      search_results[0].similarity_score if search_results else 0,
                "connector_id":   str(connector_id),
            },
        )

        return search_results

    async def delete_by_table(
        self,
        db: AsyncSession,
        connector_id: uuid.UUID,
        full_name: str,
    ) -> None:
        """
        Delete embedding for a specific table.
        Called by Sentinel when table is dropped.
        """
        await db.execute(
            delete(SchemaEmbedding).where(
                SchemaEmbedding.connector_id == connector_id,
                SchemaEmbedding.full_name == full_name,
            )
        )
        logger.info(
            "schema_store | Table deleted",
            extra={"full_name": full_name, "connector_id": str(connector_id)},
        )

    async def delete_by_connector(
        self,
        db: AsyncSession,
        connector_id: uuid.UUID,
    ) -> None:
        """
        Delete ALL embeddings for a connector.
        Called when connector is removed from system.
        Also triggers via CASCADE from RegisteredConnector delete.
        """
        result = await db.execute(
            delete(SchemaEmbedding).where(
                SchemaEmbedding.connector_id == connector_id,
            )
        )
        logger.info(
            "schema_store | All connector embeddings deleted",
            extra={
                "connector_id":  str(connector_id),
                "rows_deleted":  result.rowcount,
            },
        )

    async def get_table_count(
        self,
        db: AsyncSession,
        connector_id: uuid.UUID,
    ) -> int:
        """Count indexed tables for a connector."""
        result = await db.execute(
            select(SchemaEmbedding).where(
                SchemaEmbedding.connector_id == connector_id
            )
        )
        return len(result.fetchall())


# ── Singleton ─────────────────────────────────────────────────────────────────

_schema_store: SchemaVectorStore | None = None


def get_schema_store() -> SchemaVectorStore:
    global _schema_store
    if _schema_store is None:
        _schema_store = SchemaVectorStore()
    return _schema_store