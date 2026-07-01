"""
search_graph — traverses knowledge graph for related concepts.
Complements pgvector search with relationship-based retrieval.
Returns related tables and business concepts for a query.

Uses:
→ knowledge_graph/graph.py  in-memory graph traversal
"""

import logging
from typing import Any

logger = logging.getLogger(__name__)


async def search_graph(
    arguments: dict[str, Any],
    user_context: dict[str, Any],
) -> dict[str, Any]:
    """
    Knowledge graph search.

    Given entities extracted from a user query,
    traverses the graph to find related tables,
    columns, and business concepts.

    Example:
    entities = ["revenue", "APAC"]
    graph finds:
    → revenue → main.sales.orders.total_amount
    → APAC    → main.sales.customers.region = 'APAC'
    → orders JOIN customers via customer_id
    """
    entities     = arguments.get("entities", [])
    filters      = arguments.get("filters", {})
    max_results  = int(arguments.get("max_results", 10))

    if not entities:
        raise ValueError("entities list is required")

    try:
        from app.knowledge_graph.graph import get_knowledge_graph
        graph   = get_knowledge_graph()
        results = graph.search(
            entities=entities,
            filters=filters,
            limit=max_results,
        )

        logger.info(
            "mcp.search_graph | Complete",
            extra={
                "entities": entities,
                "results":  len(results),
            },
        )

        return {
            "results":  results,
            "entities": entities,
            "total":    len(results),
        }

    except Exception as e:
        logger.warning(f"mcp.search_graph | Graph unavailable: {e}")
        return {
            "results":  [],
            "entities": entities,
            "total":    0,
            "warning":  "Knowledge graph not yet built. Run bootstrap crawl first.",
        }