"""
Result parser — formats QueryResult for different consumers.

LLM needs: first 50 rows as clean text
Frontend needs: rows + columns + metadata
Validator needs: column list for grounding
"""

import json
from app.connectors.base import QueryResult


class ResultParser:
    """
    Formats QueryResult for different consumers.
    Stateless — all methods are pure functions.
    """

    def to_llm_text(
        self,
        result: QueryResult,
        max_rows: int = 50,
    ) -> str:
        """
        Format results as readable text for LLM interpretation.

        Example output:
        Results (3 rows):
        region | revenue
        APAC   | 4200000
        NA     | 3800000
        EMEA   | 2100000
        """
        if not result.succeeded:
            return f"Query failed: {result.error}"

        if result.is_empty:
            return "Query returned no results."

        rows = result.rows[:max_rows]
        lines = [f"Results ({result.row_count} rows):"]

        if result.truncated:
            lines.append(
                f"(Showing first {max_rows} of "
                f"{self._estimate_total(result)} rows)"
            )

        # Header
        lines.append(" | ".join(result.columns))
        lines.append("-" * 40)

        # Rows
        for row in rows:
            line = " | ".join(
                str(row.get(col, "")) for col in result.columns
            )
            lines.append(line)

        return "\n".join(lines)

    def to_frontend_dict(
        self,
        result: QueryResult,
        max_rows: int = 100,
    ) -> dict:
        """
        Format for API response to frontend.
        """
        return {
            "rows":         result.rows[:max_rows],
            "columns":      result.columns,
            "row_count":    result.row_count,
            "truncated":    result.truncated,
            "execution_ms": result.execution_ms,
            "error":        result.error,
            "sql":          result.sql,
        }

    def get_column_names(self, result: QueryResult) -> list[str]:
        """Returns column names for schema validation."""
        return result.columns

    def _estimate_total(self, result: QueryResult) -> str:
        if result.truncated:
            return f"{result.row_count}+"
        return str(result.row_count)


def get_result_parser() -> ResultParser:
    return ResultParser()