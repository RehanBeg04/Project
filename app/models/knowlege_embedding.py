"""
KnowledgeEmbedding — pgvector table for business knowledge.
Each row = one chunk from one document.
Searched at query time to find relevant business context.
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
EMBEDDING_DIM = settings.OPENAI_EMBEDDING_DIMENSIONS


class KnowledgeEmbedding(Base):
    _tablename_ = "knowledge_embeddings"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )
    source_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("knowledge_sources.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )

    # Document identity
    document_name: Mapped[str] = mapped_column(String(500), nullable=False)
    document_path: Mapped[str] = mapped_column(Text, nullable=False)
    chunk_index: Mapped[int] = mapped_column(Integer, nullable=False)

    # Chunk content
    content: Mapped[str] = mapped_column(
        Text, nullable=False
        # Raw text of this chunk
        # Injected into LLM prompt as knowledge context
    )
    chunk_hash: Mapped[str] = mapped_column(
        String(32), nullable=False
        # MD5 of content
        # Harvester uses this to detect if chunk changed
    )

    # The vector
    embedding: Mapped[list[float]] = mapped_column(
        Vector(EMBEDDING_DIM), nullable=False
    )

    ingested_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )

    # Relationships
    source: Mapped["KnowledgeSource"] = relationship(
        "KnowledgeSource", back_populates="embeddings"
    )

    # Indexes
    _table_args_ = (
        Index(
            "ix_knowledge_embeddings_source_doc_chunk",
            "source_id", "document_path", "chunk_index",
            unique=True,
        ),
    )