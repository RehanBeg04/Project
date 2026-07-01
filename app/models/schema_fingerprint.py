"""
SchemaFingerprint — MD5 hash per table per connector.
Schema Sentinel compares current vs stored fingerprint
to detect schema changes without full re-crawl.
"""

import uuid
from datetime import datetime

from sqlalchemy import DateTime, ForeignKey, Index, Integer, String
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship
from sqlalchemy.sql import func

from app.database import Base


class SchemaFingerprint(Base):
    _tablename_ = "schema_fingerprints"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )
    connector_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("registered_connectors.id", ondelete="CASCADE"),
        nullable=False,
    )
    full_name: Mapped[str] = mapped_column(
        String(500), nullable=False
        # catalog.schema.table
        # e.g. main.sales.orders
    )
    fingerprint: Mapped[str] = mapped_column(
        String(32), nullable=False
        # MD5 hex string — 32 chars always
    )
    column_count: Mapped[int] = mapped_column(Integer, nullable=False)
    crawled_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    last_checked_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
        # Updated every Sentinel run even if no change
    )

    # Relationships
    connector: Mapped["RegisteredConnector"] = relationship(
        "RegisteredConnector", back_populates="fingerprints"
    )

    # Indexes
    _table_args_ = (
        Index(
            "ix_fingerprints_connector_fullname",
            "connector_id", "full_name",
            unique=True,
            # One fingerprint per table per connector
            # ON CONFLICT DO UPDATE in upsert logic
        ),
    )