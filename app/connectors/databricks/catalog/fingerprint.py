"""
MD5 fingerprinting for schema change detection.
Schema Sentinel uses this to detect what changed since last crawl.
"""

import hashlib
import json
import logging
from dataclasses import dataclass
from datetime import datetime

from app.connectors.databricks.catalog.models import DatabricksTable, CrawlResult

logger = logging.getLogger(__name__)


@dataclass
class TableFingerprint:
    full_name: str           # catalog.schema.table
    fingerprint: str         # MD5 hash of table structure
    column_count: int
    computed_at: datetime


@dataclass
class FingerprintDiff:
    """Result of comparing two crawl fingerprints."""
    added_tables: list[str]          # New tables since last crawl
    removed_tables: list[str]        # Tables that disappeared
    modified_tables: list[str]       # Tables whose structure changed
    unchanged_tables: list[str]
    has_changes: bool

    @property
    def summary(self) -> str:
        if not self.has_changes:
            return "No schema changes detected"
        parts = []
        if self.added_tables:
            parts.append(f"{len(self.added_tables)} added")
        if self.removed_tables:
            parts.append(f"{len(self.removed_tables)} removed")
        if self.modified_tables:
            parts.append(f"{len(self.modified_tables)} modified")
        return f"Schema changes: {', '.join(parts)}"


def compute_table_fingerprint(table: DatabricksTable) -> TableFingerprint:
    """
    Compute MD5 fingerprint of a table's structure.

    What's included in fingerprint:
    - Column names (order matters — reordering = change)
    - Column data types
    - Column nullability
    - Table type (MANAGED vs EXTERNAL vs VIEW)

    What's excluded:
    - Row counts (changes constantly, not structural)
    - Comments/descriptions (handled by Knowledge Harvester)
    - Owners (not structural)
    - Timestamps

    Real example:
    Table: main.sales.orders with columns [order_id BIGINT, amount DECIMAL]
    → fingerprint: "a3f8c2d1..."

    If someone adds column discount DECIMAL:
    → fingerprint: "b7e1a4f2..." ← different → Sentinel triggers re-embed
    """
    structure = {
        "full_name": table.full_name,
        "table_type": table.table_type.value,
        "columns": [
            {
                "name": col.name,
                "data_type": col.data_type,
                "nullable": col.nullable,
                "partition_index": col.partition_index,
            }
            for col in table.columns
        ],
    }

    fingerprint_str = json.dumps(structure, sort_keys=True)
    fingerprint = hashlib.md5(fingerprint_str.encode()).hexdigest()

    return TableFingerprint(
        full_name=table.full_name,
        fingerprint=fingerprint,
        column_count=len(table.columns),
        computed_at=datetime.utcnow(),
    )


def compute_crawl_fingerprints(crawl_result: CrawlResult) -> dict[str, TableFingerprint]:
    """
    Compute fingerprints for all tables in a crawl result.
    Returns dict keyed by full_name for fast lookup.
    """
    fingerprints = {}
    for catalog in crawl_result.catalogs:
        for schema in catalog.schemas:
            for table in schema.tables:
                fp = compute_table_fingerprint(table)
                fingerprints[table.full_name] = fp
    return fingerprints


def diff_fingerprints(
    previous: dict[str, TableFingerprint],
    current: dict[str, TableFingerprint],
) -> FingerprintDiff:
    """
    Compare previous crawl fingerprints against current.
    Used by Schema Sentinel to decide what needs re-embedding.

    Real example:
    Previous crawl: {main.sales.orders: "a3f8", main.sales.customers: "b4c2"}
    Current crawl:  {main.sales.orders: "x9y1", main.sales.products: "d5e3"}

    Result:
    - added: [main.sales.products]      ← new table
    - removed: [main.sales.customers]   ← dropped table
    - modified: [main.sales.orders]     ← fingerprint changed (column added/removed/modified)
    - unchanged: []
    """
    previous_keys = set(previous.keys())
    current_keys = set(current.keys())

    added = list(current_keys - previous_keys)
    removed = list(previous_keys - current_keys)

    common = previous_keys & current_keys
    modified = [
        name for name in common
        if previous[name].fingerprint != current[name].fingerprint
    ]
    unchanged = [
        name for name in common
        if previous[name].fingerprint == current[name].fingerprint
    ]

    diff = FingerprintDiff(
        added_tables=sorted(added),
        removed_tables=sorted(removed),
        modified_tables=sorted(modified),
        unchanged_tables=sorted(unchanged),
        has_changes=bool(added or removed or modified),
    )

    logger.info(
        "databricks.fingerprint | Diff computed",
        extra={
            "added": len(added),
            "removed": len(removed),
            "modified": len(modified),
            "unchanged": len(unchanged),
        },
    )

    return diff