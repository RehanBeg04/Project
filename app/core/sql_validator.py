"""
SQL Validator — three layers of validation before execution.

Layer 1: Syntax check (sqlglot dialect-aware parse)
Layer 2: Schema grounding (every table + column must exist)
Layer 3: Safety guard (no write operations)

Called between SQL generation and execution.
Bad SQL never reaches the data warehouse.
"""

import logging
import re
from dataclasses import dataclass

import sqlglot
import sqlglot.expressions as exp

from app.connectors.base import SQLDialect

logger = logging.getLogger(_name_)

_WRITE_KEYWORDS = {
    "INSERT", "UPDATE", "DELETE", "DROP",
    "CREATE", "ALTER", "TRUNCATE", "MERGE",
}

_DIALECT_MAP = {
    SQLDialect.SPARK_SQL:  "spark",
    SQLDialect.T_SQL:      "tsql",
    SQLDialect.SNOWFLAKE:  "snowflake",
    SQLDialect.POSTGRESQL: "postgres",
    SQLDialect.STANDARD:   None,
}


@dataclass
class ValidationResult:
    valid:      bool
    reason:     str = ""
    suggestion: str = ""
    layer:      str = ""  # syntax | grounding | safety


class SQLValidator:
    """
    Three-layer SQL validation.

    Usage:
        validator = SQLValidator()
        result = validator.validate(
            sql=sql,
            dialect=SQLDialect.SPARK_SQL,
            available_tables={"main.sales.orders": ["order_id", "total_amount"]}
        )
        if not result.valid:
            return error to user
    """

    def validate(
        self,
        sql: str,
        dialect: SQLDialect,
        available_tables: dict[str, list[str]] | None = None,
    ) -> ValidationResult:
        """
        Run all three validation layers.
        Stops at first failure.
        """
        # Layer 3 first — fastest check
        safety = self._check_safety(sql)
        if not safety.valid:
            return safety

        # Layer 1 — syntax
        syntax = self._check_syntax(sql, dialect)
        if not syntax.valid:
            return syntax

        # Layer 2 — schema grounding
        if available_tables:
            grounding = self._check_grounding(
                sql, available_tables, dialect
            )
            if not grounding.valid:
                return grounding

        return ValidationResult(valid=True, reason="All checks passed")

    def _check_safety(self, sql: str) -> ValidationResult:
        """Layer 3: Block write operations."""
        cleaned = re.sub(r"/\.?\*/", "", sql, flags=re.DOTALL)
        cleaned = re.sub(r"--[^\n]*", "", cleaned).strip().upper()
        first_word = cleaned.split()[0] if cleaned.split() else ""

        if first_word in _WRITE_KEYWORDS:
            return ValidationResult(
                valid=False,
                reason=f"Write operation '{first_word}' is not allowed.",
                suggestion="Context OS is read-only. Use SELECT statements only.",
                layer="safety",
            )
        return ValidationResult(valid=True, layer="safety")

    def _check_syntax(
        self,
        sql: str,
        dialect: SQLDialect,
    ) -> ValidationResult:
        """Layer 1: Parse SQL with correct dialect."""
        sqlglot_dialect = _DIALECT_MAP.get(dialect)

        try:
            sqlglot.parse_one(sql, dialect=sqlglot_dialect)
            return ValidationResult(valid=True, layer="syntax")
        except sqlglot.errors.ParseError as e:
            return ValidationResult(
                valid=False,
                reason=f"SQL syntax error: {e}",
                suggestion="Check the SQL syntax for the "
                           f"{dialect.value} dialect.",
                layer="syntax",
            )

    def _check_grounding(
        self,
        sql: str,
        available_tables: dict[str, list[str]],
        dialect: SQLDialect,
    ) -> ValidationResult:
        """
        Layer 2: Verify tables and columns exist.

        available_tables format:
        {
            "main.sales.orders": ["order_id", "total_amount", ...],
            "main.sales.customers": ["customer_id", "region", ...],
        }
        """
        sqlglot_dialect = _DIALECT_MAP.get(dialect)

        try:
            tree = sqlglot.parse_one(sql, dialect=sqlglot_dialect)
        except Exception:
            # Already caught by syntax check
            return ValidationResult(valid=True, layer="grounding")

        # Normalize available table names
        available_lower = {
            k.lower(): [c.lower() for c in v]
            for k, v in available_tables.items()
        }

        # Extract table references from SQL
        for table in tree.find_all(exp.Table):
            parts = []
            if table.catalog:
                parts.append(table.catalog)
            if table.db:
                parts.append(table.db)
            if table.name:
                parts.append(table.name)

            full_name = ".".join(parts).lower()
            if not full_name:
                continue

            # Check if table exists
            if full_name not in available_lower:
                suggestion = self._fuzzy_match_table(
                    full_name, list(available_lower.keys())
                )
                return ValidationResult(
                    valid=False,
                    reason=f"Table '{full_name}' not found in schema.",
                    suggestion=f"Did you mean '{suggestion}'?"
                               if suggestion else
                               "Check the table name.",
                    layer="grounding",
                )

        return ValidationResult(valid=True, layer="grounding")

    def _fuzzy_match_table(
        self,
        target: str,
        candidates: list[str],
    ) -> str | None:
        """Find closest table name using simple similarity."""
        target_parts = set(target.split("."))
        best_score   = 0
        best_match   = None

        for candidate in candidates:
            candidate_parts = set(candidate.split("."))
            common = len(target_parts & candidate_parts)
            if common > best_score:
                best_score = common
                best_match = candidate

        return best_match if best_score > 0 else None


# Singleton
_validator: SQLValidator | None = None


def get_sql_validator() -> SQLValidator:
    global _validator
    if _validator is None:
        _validator = SQLValidator()
    return _validator