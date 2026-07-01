"""
KnowledgeSource — registered knowledge ingestion sources.
SharePoint, Confluence, S3, Azure Blob, OneDrive, local uploads.
"""

import uuid
from datetime import datetime

from sqlalchemy import Boolean, DateTime, ForeignKey, String, Text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship
from sqlalchemy.sql import func

from app.database import Base


class KnowledgeSource(Base):
    _tablename_ = "knowledge_sources"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )
    org_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("organisations.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    source_type: Mapped[str] = mapped_column(
        String(50), nullable=False
        # sharepoint | confluence | s3 | azure_blob
        # onedrive | local
    )
    credentials_encrypted: Mapped[str | None] = mapped_column(
        Text, nullable=True
        # Fernet encrypted — SP creds, API tokens etc.
        # None for local uploads
    )
    config_json: Mapped[str] = mapped_column(
        Text, nullable=False, default="{}"
        # site_url, space_key, bucket_name etc.
    )
    is_active: Mapped[bool] = mapped_column(Boolean, default=True)
    last_ingested_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    chunk_count: Mapped[int] = mapped_column(default=0)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )

    # Relationships
    embeddings: Mapped[list["KnowledgeEmbedding"]] = relationship(
        "KnowledgeEmbedding",
        back_populates="source",
        cascade="all, delete-orphan",
    )