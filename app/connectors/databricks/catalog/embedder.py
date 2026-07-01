"""
Catalog Embedder — the bridge between schema crawl and pgvector.

Takes CrawlResult from crawler.
For each table:
  1. Generates MD file content
  2. Embeds via OpenAI
  3. Stores vector in schema_embeddings (pgvector)
  4. Stores fingerprint in schema_fingerprints (Postgres)

This is what makes schema crawl useful.
Without this — crawl output goes nowhere.
"""

import json
import logging
import uuid
from datetime import datetime
from pathlib import Path

from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.dialects.postgresql import insert

from app.connectors.databricks.catalog.models import (
    CrawlResult,
    DatabricksTable,
)
from app.connectors.databricks.catalog.fingerprint import (
    compute_table_fingerprint,
)
from app.models.schema_fingerprint import SchemaFingerprint
from app.models.schema_embedding import SchemaEmbedding
from app.vector.embedder import get_embedder
from app.config import get_settings

logger = logging.getLogger(_name_)
settings = get_settings()

# MD files stored here
CONTEXT_DOCS_DIR = Path("context_docs/schema")


def generate_table_md(table: DatabricksTable) -> str:
    """
    Generate MD file content for a single table.
    This is what the LLM reads to understand the schema.

    Example output:
    # Table: main.sales.orders
    *Type:* MANAGED | *Format:* DELTA
    *Description:* All customer orders since 2020

    ## Columns
    | Column | Type | Nullable | Description |
    ...

    ## SQL Pattern
    SELECT * FROM main.sales.orders LIMIT 100
    """
    lines = []

    # Header
    lines.append(f"# Table: {table.full_name}")
    lines.append(
        f"*Type:* {table.table_type.value} | "
        f"*Format:* {table.data_source_format or 'UNKNOWN'}"
    )
    if table.owner:
        lines.append(f"*Owner:* {table.owner}")
    if table.comment:
        lines.append(f"*Description:* {table.comment}")
    lines.append("")

    # Columns table
    lines.append("## Columns")
    lines.append("| Column | Type | Nullable | Description |")
    lines.append("|--------|------|----------|-------------|")
    for col in table.columns:
        nullable = "YES" if col.nullable else "NO"
        description = col.comment or ""
        lines.append(
            f"| {col.name} | {col.data_type} "
            f"| {nullable} | {description} |"
        )
    lines.append("")

    # Relationships hint
    fk_cols = [
        c for c in table.columns
        if c.comment and "fk" in c.comment.lower()
    ]
    if fk_cols:
        lines.append("## Relationships")
        for col in fk_cols:
            lines.append(f"→ {col.name}: {col.comment}")
        lines.append("")

    # SQL pattern
    lines.append("## SQL Pattern")
    col_names = ", ".join(c.name for c in table.columns[:5])
    lines.append(f"sql")
    lines.append(
        f"SELECT {col_names} "
        f"FROM {table.full_name} "
        f"LIMIT 100"
    )
    lines.append("")

    return "\n".join(lines)


def generate_embedding_text(table: DatabricksTable) -> str:
    """
    Rich text sent to OpenAI for embedding.
    More context than prompt_text — includes everything.
    """
    parts = [
        f"Table: {table.full_name} ({table.table_type.value})",
    ]
    if table.comment:
        parts.append(f"Description: {table.comment}")
    if table.owner:
        parts.append(f"Owner: {table.owner}")
    if table.data_source_format:
        parts.append(f"Format: {table.data_source_format}")

    col_parts = []
    for col in table.columns:
        col_text = f"{col.name} ({col.data_type})"
        if not col.nullable:
            col_text += " NOT NULL"
        if col.comment:
            col_text += f" — {col.comment}"
        col_parts.append(col_text)

    if col_parts:
        parts.append("Columns: " + " | ".join(col_parts))

    return "\n".join(parts)


class CatalogEmbedder:
    """
    Embeds crawled schemas into pgvector + Postgres.

    Called by:
    → bootstrap script (full crawl)
    → connector.py bootstrap_crawl()
    → schema_sentinel.py (partial — changed tables only)

    Always async — embedding is IO bound (OpenAI API calls).
    """

    def _init_(self):
        self._embedder = get_embedder()
        CONTEXT_DOCS_DIR.mkdir(parents=True, exist_ok=True)

    async def embed_crawl_result(
        self,
        db: AsyncSession,
        connector_id: uuid.UUID,
        crawl_result: CrawlResult,
        save_md_files: bool = True,
    ) -> dict:
        """
        Main entry point.
        Processes full CrawlResult — all catalogs, schemas, tables.

        Returns summary:
        {
            tables_embedded: 47,
            tables_failed: 2,
            fingerprints_stored: 47,
            duration_seconds: 12.3
        }
        """
        import time
        start = time.monotonic()

        tables_embedded = 0
        tables_failed = 0
        all_tables = []

        # Collect all tables from crawl result
        for catalog in crawl_result.catalogs:
            for schema in catalog.schemas:
                for table in schema.tables:
                    all_tables.append(table)

        logger.info(
            "catalog_embedder | Starting embedding",
            extra={
                "connector_id": str(connector_id),
                "total_tables": len(all_tables),
            },
        )

        # Process in batches
        batch_size = 10
        for i in range(0, len(all_tables), batch_size):
            batch = all_tables[i: i + batch_size]

            # Generate embedding texts for batch
            embedding_texts = [
                generate_embedding_text(t) for t in batch
            ]

            # Embed batch via OpenAI
            try:
                vectors = await self._embedder.embed_batch(
                    embedding_texts
                )
            except Exception as e:
                logger.error(
                    "catalog_embedder | Batch embedding failed",
                    extra={
                        "batch_start": i,
                        "error": str(e),
                    },
                )
                tables_failed += len(batch)
                continue

            # Store each table
            for table, vector in zip(batch, vectors):
                try:
                    await self._store_table(
                        db=db,
                        connector_id=connector_id,
                        table=table,
                        vector=vector,
                        save_md=save_md_files,
                    )
                    tables_embedded += 1
                except Exception as e:
                    logger.error(
                        "catalog_embedder | Failed to store table",
                        extra={
                            "table": table.full_name,
                            "error": str(e),
                        },
                    )
                    tables_failed += 1

            # Commit batch
            await db.commit()

            logger.info(
                f"catalog_embedder | Batch {i // batch_size + 1} done",
                extra={
                    "embedded": tables_embedded,
                    "failed": tables_failed,
                    "remaining": len(all_tables) - i - len(batch),
                },
            )

        duration = time.monotonic() - start

        logger.info(
            "catalog_embedder | Embedding complete",
            extra={
                "connector_id":      str(connector_id),
                "tables_embedded":   tables_embedded,
                "tables_failed":     tables_failed,
                "duration_seconds":  round(duration, 2),
            },
        )

        return {
            "tables_embedded":    tables_embedded,
            "tables_failed":      tables_failed,
            "fingerprints_stored": tables_embedded,
            "duration_seconds":   round(duration, 2),
        }

    async def embed_single_table(
        self,
        db: AsyncSession,
        connector_id: uuid.UUID,
        table: DatabricksTable,
        save_md: bool = True,
    ) -> bool:
        """
        Embed a single table.
        Called by Schema Sentinel for changed tables only.
        """
        try:
            embedding_text = generate_embedding_text(table)
            vector = await self._embedder.embed_text(embedding_text)
            await self._store_table(
                db=db,
                connector_id=connector_id,
                table=table,
                vector=vector,
                save_md=save_md,
            )
            await db.commit()
            return True
        except Exception as e:
            logger.error(
                "catalog_embedder | Single table embed failed",
                extra={
                    "table": table.full_name,
                    "error": str(e),
                },
            )
            await db.rollback()
            return False

    async def _store_table(
        self,
        db: AsyncSession,
        connector_id: uuid.UUID,
        table: DatabricksTable,
        vector: list[float],
        save_md: bool,
    ) -> None:
        """
        Store table vector + fingerprint in Postgres.
        Uses upsert — safe to call multiple times.
        """
        # Generate content
        md_content = generate_table_md(table)
        prompt_text = table.to_prompt_text()
        embedding_text = generate_embedding_text(table)
        fingerprint = compute_table_fingerprint(table)
        column_names = [c.name for c in table.columns]
        now = datetime.utcnow()

        # Save MD file to disk
        if save_md:
            self._save_md_file(table, md_content)

        # Upsert schema_embeddings (pgvector)
        embed_stmt = insert(SchemaEmbedding).values(
            id=uuid.uuid4(),
            connector_id=connector_id,
            full_name=table.full_name,
            catalog=table.catalog,
            schema_name=table.schema,
            table_name=table.name,
            table_type=table.table_type.value,
            prompt_text=prompt_text,
            embedding_text=embedding_text,
            column_names=json.dumps(column_names),
            embedding=vector,
            fingerprint=fingerprint.fingerprint,
            crawled_at=now,
            updated_at=now,
        ).on_conflict_do_update(
            index_elements=["connector_id", "full_name"],
            set_={
                "prompt_text":    prompt_text,
                "embedding_text": embedding_text,
                "column_names":   json.dumps(column_names),
                "embedding":      vector,
                "fingerprint":    fingerprint.fingerprint,
                "crawled_at":     now,
                "updated_at":     now,
            },
        )
        await db.execute(embed_stmt)

        # Upsert schema_fingerprints
        fp_stmt = insert(SchemaFingerprint).values(
            id=uuid.uuid4(),
            connector_id=connector_id,
            full_name=table.full_name,
            fingerprint=fingerprint.fingerprint,
            column_count=fingerprint.column_count,
            crawled_at=now,
            last_checked_at=now,
        ).on_conflict_do_update(
            index_elements=["connector_id", "full_name"],
            set_={
                "fingerprint":      fingerprint.fingerprint,
                "column_count":     fingerprint.column_count,
                "crawled_at":       now,
                "last_checked_at":  now,
            },
        )
        await db.execute(fp_stmt)

        logger.debug(
            "catalog_embedder | Table stored",
            extra={
                "full_name":   table.full_name,
                "columns":     len(table.columns),
                "fingerprint": fingerprint.fingerprint,
            },
        )

    def _save_md_file(
        self,
        table: DatabricksTable,
        content: str,
    ) -> None:
        """
        Save MD file to context_docs/schema/.
        Filename: databricks_{catalog}{schema}{table}.md
        """
        filename = (
            f"databricks_"
            f"{table.catalog}_"
            f"{table.schema}_"
            f"{table.name}.md"
        ).replace(".", "_")

        filepath = CONTEXT_DOCS_DIR / filename
        filepath.write_text(content, encoding="utf-8")

        logger.debug(
            "catalog_embedder | MD file saved",
            extra={"path": str(filepath)},
        )


# Singleton
_embedder: CatalogEmbedder | None = None


def get_catalog_embedder() -> CatalogEmbedder:
    global _embedder
    if _embedder is None:
        _embedder = CatalogEmbedder()
    return _embedder