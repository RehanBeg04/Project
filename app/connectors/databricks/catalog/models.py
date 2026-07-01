"""
Databricks catalog metadata models.

Shared contract between:

Databricks Crawler
        ↓
Schema Sentinel
        ↓
Knowledge Harvester
        ↓
Embedding Pipeline
        ↓
Qdrant / Vector DB
        ↓
Semantic Retrieval
        ↓
SQL Generation Agent

Keep this file dependency-light.
"""


import hashlib
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any


# ============================================================
# ENUMS
# ============================================================


class TableType(str, Enum):
    TABLE = "TABLE"
    VIEW = "VIEW"
    EXTERNAL = "EXTERNAL"
    MANAGED = "MANAGED"
    STREAMING = "STREAMING"
    UNKNOWN = "UNKNOWN"


class AccessStatus(str, Enum):
    ACCESSIBLE = "accessible"
    PERMISSION_DENIED = "permission_denied"
    NOT_FOUND = "not_found"
    ERROR = "error"


# ============================================================
# COLUMN
# ============================================================


@dataclass(slots=True)
class DatabricksColumn:
    name: str
    data_type: str
    nullable: bool = True

    comment: str | None = None
    partition_index: int | None = None

    tags: dict[str, str] = field(default_factory=dict)

    def to_embedding_text(self) -> str:
        parts = [
            f"Column: {self.name}",
            f"Type: {self.data_type}",
        ]

        if not self.nullable:
            parts.append("NOT NULL")

        if self.comment:
            parts.append(f"Description: {self.comment}")

        if self.partition_index is not None:
            parts.append(
                f"Partition Key Position: {self.partition_index}"
            )

        if self.tags:
            tag_text = ", ".join(
                f"{k}={v}" for k, v in self.tags.items()
            )
            parts.append(f"Tags: {tag_text}")

        return " | ".join(parts)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


# ============================================================
# TABLE
# ============================================================


@dataclass(slots=True)
class DatabricksTable:
    catalog: str
    schema: str
    name: str
    full_name: str

    table_type: TableType

    columns: list[DatabricksColumn] = field(default_factory=list)

    comment: str | None = None
    owner: str | None = None

    row_count: int | None = None
    size_bytes: int | None = None

    created_at: datetime | None = None
    updated_at: datetime | None = None

    tags: dict[str, str] = field(default_factory=dict)

    data_source_format: str | None = None
    storage_location: str | None = None

    access_status: AccessStatus = AccessStatus.ACCESSIBLE

    # ========================================================
    # VECTOR DB ID
    # ========================================================

    @property
    def vector_id(self) -> str:
        return hashlib.sha256(
            self.full_name.encode("utf-8")
        ).hexdigest()

    # ========================================================
    # EMBEDDING TEXT
    # ========================================================

    def to_embedding_text(self) -> str:
        parts = [
            f"Table: {self.full_name}",
            f"Type: {self.table_type.value}",
        ]

        if self.comment:
            parts.append(f"Description: {self.comment}")

        if self.owner:
            parts.append(f"Owner: {self.owner}")

        if self.row_count is not None:
            parts.append(
                f"Approximate Rows: {self.row_count:,}"
            )

        if self.data_source_format:
            parts.append(
                f"Format: {self.data_source_format}"
            )

        if self.columns:
            parts.append(
                "Columns: "
                + " | ".join(
                    c.to_embedding_text()
                    for c in self.columns
                )
            )

        if self.tags:
            tag_text = ", ".join(
                f"{k}={v}"
                for k, v in self.tags.items()
            )
            parts.append(f"Tags: {tag_text}")

        return "\n".join(parts)

    # ========================================================
    # PROMPT TEXT
    # ========================================================

    def to_prompt_text(self) -> str:
        lines = [
            f"-- {self.full_name}",
            f"-- Type: {self.table_type.value}",
        ]

        if self.comment:
            lines.append(f"-- {self.comment}")

        lines.append(
            f"CREATE TABLE {self.full_name} ("
        )

        column_lines = []

        for column in self.columns:
            line = (
                f"    {column.name} "
                f"{column.data_type}"
            )

            if not column.nullable:
                line += " NOT NULL"

            column_lines.append(line)

        lines.append(",\n".join(column_lines))
        lines.append(");")

        return "\n".join(lines)

    # ========================================================
    # VECTOR PAYLOAD
    # ========================================================

    def to_vector_payload(self) -> dict[str, Any]:
        return {
            "catalog": self.catalog,
            "schema": self.schema,
            "table": self.name,
            "full_name": self.full_name,
            "table_type": self.table_type.value,
            "owner": self.owner,
            "comment": self.comment,
            "column_count": len(self.columns),
            "format": self.data_source_format,
            "updated_at": (
                self.updated_at.isoformat()
                if self.updated_at
                else None
            ),
        }

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


# ============================================================
# SCHEMA
# ============================================================


@dataclass(slots=True)
class DatabricksSchema:
    catalog: str
    name: str
    full_name: str

    comment: str | None = None
    owner: str | None = None

    tables: list[DatabricksTable] = field(default_factory=list)

    access_status: AccessStatus = AccessStatus.ACCESSIBLE

    tags: dict[str, str] = field(default_factory=dict)

    @property
    def table_count(self) -> int:
        return len(self.tables)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


# ============================================================
# CATALOG
# ============================================================


@dataclass(slots=True)
class DatabricksCatalog:
    name: str

    comment: str | None = None
    owner: str | None = None

    schemas: list[DatabricksSchema] = field(default_factory=list)

    access_status: AccessStatus = AccessStatus.ACCESSIBLE

    @property
    def schema_count(self) -> int:
        return len(self.schemas)

    @property
    def table_count(self) -> int:
        return sum(
            len(schema.tables)
            for schema in self.schemas
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


# ============================================================
# CRAWL RESULT
# ============================================================


@dataclass(slots=True)
class CrawlResult:
    catalogs: list[DatabricksCatalog] = field(
        default_factory=list
    )

    total_catalogs: int = 0
    total_schemas: int = 0
    total_tables: int = 0
    total_columns: int = 0

    skipped_catalogs: list[str] = field(
        default_factory=list
    )

    skipped_schemas: list[str] = field(
        default_factory=list
    )

    skipped_tables: list[str] = field(
        default_factory=list
    )

    errors: list[str] = field(
        default_factory=list
    )

    crawl_duration_seconds: float = 0.0

    crawled_at: datetime = field(
        default_factory=lambda: datetime.now(
            timezone.utc
        )
    )

    @property
    def success_rate(self) -> float:
        attempted = (
            self.total_tables
            + len(self.skipped_tables)
        )

        if attempted == 0:
            return 100.0

        return round(
            (self.total_tables / attempted) * 100,
            2,
        )

    @property
    def has_errors(self) -> bool:
        return bool(self.errors)

    @property
    def total_objects(self) -> int:
        return (
            self.total_catalogs
            + self.total_schemas
            + self.total_tables
            + self.total_columns
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)