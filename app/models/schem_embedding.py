"""
SchemaEmbedding — pgvector table for schema semantic search.

Each row = one table from one connector.
embedding column = 1536-dim vector from OpenAI.
Searched at query time to find relevant tables.

IVFFlat index created after data load (not on empty table).
"""

import uuid
from datetime import datetime

from pgvector.sqlalchemy import Vector
from sqlalchemy import DateTime, ForeignKey, Index, Integer, String, Text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship
from sqlalchemy.sql import func

from app.database import Base
from app.config import get_settings

settings = get_settings()
EMBEDDING_DIM = settings.OPENAI_EMBEDDING_DIMENSIONS  # 1536


class SchemaEmbedding(Base):
    _tablename_ = "schema_embeddings"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )
    connector_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("registered_connectors.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )

    # Table identity
    full_name: Mapped[str] = mapped_column(
        String(500), nullable=False
        # catalog.schema.table
    )
    catalog: Mapped[str] = mapped_column(String(255), nullable=False)
    schema_name: Mapped[str] = mapped_column(String(255), nullable=False)
    table_name: Mapped[str] = mapped_column(String(255), nullable=False)
    table_type: Mapped[str] = mapped_column(
        String(50), nullable=False, default="UNKNOWN"
    )

    # Content for LLM prompt (CREATE TABLE format)
    prompt_text: Mapped[str] = mapped_column(
        Text, nullable=False
        # Injected directly into SQL generation prompt
        # Format: -- comment\nCREATE TABLE ...\n
    )

    # Content used for embedding
    embedding_text: Mapped[str] = mapped_column(
        Text, nullable=False
        # Richer than prompt_text — includes descriptions, tags
        # This is what was embedded to produce the vector
    )

    # Column metadata for schema grounding
    column_names: Mapped[str] = mapped_column(
        Text, nullable=False, default="[]"
        # JSON array of column names
        # Used by sql_validator for schema grounding
        # Without hitting DB on every validation
    )

    # The vector — 1536 dimensions for text-embedding-3-small
    embedding: Mapped[list[float]] = mapped_column(
        Vector(EMBEDDING_DIM), nullable=False
    )

    # Fingerprint for change detection
    fingerprint: Mapped[str] = mapped_column(
        String(32), nullable=False
        # MD5 of table structure
        # Matches schema_fingerprints.fingerprint
    )

    crawled_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )

    # Relationships
    connector: Mapped["RegisteredConnector"] = relationship(
        "RegisteredConnector",
        back_populates="schema_embeddings",
    )

    # Indexes
    _table_args_ = (
        Index(
            "ix_schema_embeddings_connector_fullname",
            "connector_id", "full_name",
            unique=True,
        ),
        Index(
            "ix_schema_embeddings_connector",
            "connector_id",
        ),
        # IVFFlat vector index created separately after data load
        # See: scripts/create_vector_indexes.py
        # Cannot create on empty table — needs data first
    )