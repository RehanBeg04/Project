"""
Message — every turn in a conversation session.
Both user messages and assistant responses stored here.
"""

import uuid
from datetime import datetime

from sqlalchemy import DateTime, ForeignKey, Integer, String, Text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship
from sqlalchemy.sql import func

from app.database import Base


class Message(Base):
    _tablename_ = "messages"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )
    session_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("conversation_sessions.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    role: Mapped[str] = mapped_column(
        String(20), nullable=False
        # user | assistant | system
    )
    content: Mapped[str] = mapped_column(
        Text, nullable=False
        # user: natural language question
        # assistant: business insight answer
    )

    # Assistant turn extras (null for user messages)
    sql_generated: Mapped[str | None] = mapped_column(
        Text, nullable=True
        # SQL that was generated and executed
    )
    sql_result_summary: Mapped[str | None] = mapped_column(
        Text, nullable=True
        # Brief summary of result rows
        # e.g. "3 rows returned"
    )
    tables_used: Mapped[str | None] = mapped_column(
        Text, nullable=True
        # JSON array of full_names used
        # e.g. ["main.sales.orders", "main.sales.customers"]
    )
    tokens_used: Mapped[int] = mapped_column(Integer, default=0)
    execution_ms: Mapped[int] = mapped_column(Integer, default=0)
    pipeline_step_failed: Mapped[str | None] = mapped_column(
        String(100), nullable=True
        # If pipeline failed — which step
        # e.g. "sql_validator" | "executor"
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )

    # Relationships
    session: Mapped["ConversationSession"] = relationship(
        "ConversationSession", back_populates="messages"
    )