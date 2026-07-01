"""
RegisteredConnector — every data source registered by an admin.
Credentials stored encrypted — NEVER plaintext.
"""

import uuid
from datetime import datetime

from sqlalchemy import Boolean, DateTime, ForeignKey, String, Text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship
from sqlalchemy.sql import func

from app.database import Base


class RegisteredConnector(Base):
    _tablename_ = "registered_connectors"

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
    created_by: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("users.id", ondelete="SET NULL"),
        nullable=True,
    )
    name: Mapped[str] = mapped_column(
        String(255), nullable=False
        # human label e.g. "Databricks Production"
    )
    connector_type: Mapped[str] = mapped_column(
        String(50), nullable=False, index=True
        # databricks | fabric | snowflake | synapse | postgresql
    )
    credentials_encrypted: Mapped[str] = mapped_column(
        Text, nullable=False
        # Fernet encrypted JSON blob
        # Contains: host, token/SP creds, http_path etc.
        # Decrypted only at runtime by connector factory
    )
    config_json: Mapped[str] = mapped_column(
        Text, nullable=False, default="{}"
        # Non-sensitive config: catalog filter, schema filter,
        # batch size, excluded catalogs etc.
        # Stored as plain JSON — no secrets here
    )
    is_active: Mapped[bool] = mapped_column(Boolean, default=True)
    status: Mapped[str] = mapped_column(
        String(50), default="unknown"
        # healthy | degraded | unhealthy | unknown
    )
    last_tested_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_crawled_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
    )

    # Relationships
    fingerprints: Mapped[list["SchemaFingerprint"]] = relationship(
        "SchemaFingerprint",
        back_populates="connector",
        cascade="all, delete-orphan",
    )
    schema_embeddings: Mapped[list["SchemaEmbedding"]] = relationship(
        "SchemaEmbedding",
        back_populates="connector",
        cascade="all, delete-orphan",
    )
    sessions: Mapped[list["ConversationSession"]] = relationship(
        "ConversationSession",
        back_populates="connector",
    )