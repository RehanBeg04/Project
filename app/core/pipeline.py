"""
Pipeline — 8-step query orchestrator.

One process() call executes the full flow:
Step 1: Load session context (Redis)
Step 2: Extract intent (Haiku)
Step 3: Resolve relevant schemas (pgvector)
Step 4: Resolve knowledge context (pgvector)
Step 5: Generate SQL (Sonnet)
Step 6: Validate SQL (sqlglot)
Step 7: Execute SQL (Databricks connector)
Step 8: Interpret results + update context

Returns PipelineResult with everything user needs.
"""

import logging
import uuid
from dataclasses import dataclass, field

from sqlalchemy.ext.asyncio import AsyncSession
from app.connectors.base import QueryResult
from app.connectors.registry import get_registry
from app.core.context_manager import get_context_manager
from app.core.llm import get_llm_client
from app.core.schema_resolver import get_schema_resolver
from app.core.sql_validator import get_sql_validator
from app.vector.knowledge_store import get_knowledge_store

logger = logging.getLogger(__name__)


@dataclass
class PipelineResult:
    """Complete result returned to API layer."""
    answer:          str          = ""
    sql:             str          = ""
    rows:            list[dict]   = field(default_factory=list)
    columns:         list[str]    = field(default_factory=list)
    row_count:       int          = 0
    tables_used:     list[str]    = field(default_factory=list)
    token_usage:     dict         = field(default_factory=dict)
    context_summary: str          = ""
    error:           str | None   = None
    failed_step:     str | None   = None
    execution_ms:    int          = 0

    @property
    def succeeded(self) -> bool:
        return self.error is None


class Pipeline:
    """
    8-step query pipeline.

    Every step:
    → Logs what it's doing
    → Has its own error handling
    → On failure: returns PipelineResult with error
    → Never crashes the whole request
    """

    def __init__(self):
        self._context  = get_context_manager()
        self._llm      = get_llm_client()
        self._resolver = get_schema_resolver()
        self._knowledge = get_knowledge_store()
        self._validator = get_sql_validator()
        self._registry  = get_registry()

    async def process(
        self,
        db: AsyncSession,
        query: str,
        session_id: str,
        user_id: str,
        connector_id: str,
    ) -> PipelineResult:
        """
        Main entry point. Runs all 8 steps.
        Returns PipelineResult regardless of success/failure.
        """
        import time
        start = time.monotonic()

        logger.info(
            "pipeline | Starting",
            extra={
                "session_id":   session_id,
                "query":        query[:100],
                "connector_id": connector_id,
            },
        )

        # ── Step 1: Load Session Context ──────────────────────
        try:
            session_state = await self._context.get_state(session_id)
            if not session_state:
                session_state = await self._context.init_session(
                    session_id=session_id,
                    user_id=user_id,
                    connector_id=connector_id,
                )
            llm_context = await self._context.build_llm_context(
                session_id
            )
            logger.info("pipeline | Step 1 complete: context loaded")
        except Exception as e:
            logger.error(f"pipeline | Step 1 failed: {e}")
            return self._error_result("context_load", str(e))

        # ── Step 2: Extract Intent ─────────────────────────────
        try:
            intent = await self._llm.extract_intent(
                query=query,
                session_context=session_state,
            )
            logger.info(
                "pipeline | Step 2 complete: intent extracted",
                extra={
                    "metrics":     intent.metrics,
                    "time_period": intent.time_period,
                    "confidence":  intent.confidence,
                },
            )
        except Exception as e:
            logger.error(f"pipeline | Step 2 failed: {e}")
            intent = None  # Non-fatal — continue without intent

        # ── Step 3: Resolve Schema ─────────────────────────────
        try:
            connector_uuid = uuid.UUID(connector_id)
            schema_context, tables_used = await self._resolver.resolve(
                db=db,
                query=query,
                connector_id=connector_uuid,
                active_tables=session_state.get("active_tables", []),
            )

            if not schema_context:
                return self._error_result(
                    "schema_resolver",
                    "No relevant tables found for this query. "
                    "Try rephrasing or check if schemas are indexed.",
                )
            logger.info(
                "pipeline | Step 3 complete: schema resolved",
                extra={"tables": tables_used},
            )
        except Exception as e:
            logger.error(f"pipeline | Step 3 failed: {e}")
            return self._error_result("schema_resolver", str(e))

        # ── Step 4: Resolve Knowledge ──────────────────────────
        try:
            knowledge_results = await self._knowledge.search_knowledge(
                db=db,
                query_text=query,
                limit=3,
            )
            knowledge_context = "\n\n".join([
                r.content for r in knowledge_results
            ])
            logger.info(
                "pipeline | Step 4 complete: knowledge resolved",
                extra={"chunks": len(knowledge_results)},
            )
        except Exception as e:
            logger.warning(f"pipeline | Step 4 failed (non-fatal): {e}")
            knowledge_context = ""  # Non-fatal

        # ── Step 5: Generate SQL ───────────────────────────────
        try:
            connector = self._registry.get(connector_id)
            dialect   = connector.get_dialect()

            sql_result = await self._llm.generate_sql(
                query=query,
                schema_context=schema_context,
                knowledge_context=knowledge_context,
                session_context=llm_context,
                dialect=dialect.value,
            )
            logger.info(
                "pipeline | Step 5 complete: SQL generated",
                extra={"sql": sql_result.sql[:100]},
            )
        except Exception as e:
            logger.error(f"pipeline | Step 5 failed: {e}")
            return self._error_result("sql_generation", str(e))

        # ── Step 6: Validate SQL ───────────────────────────────
        try:
            # Build available tables for grounding
            available_tables = {}
            from app.vector.schema_store import get_schema_store
            store = get_schema_store()
            schema_results = await store.search_schemas(
                db=db,
                query_text=query,
                connector_id=connector_uuid,
                limit=20,
            )
            for r in schema_results:
                available_tables[r.full_name] = r.column_names

            validation = self._validator.validate(
                sql=sql_result.sql,
                dialect=dialect,
                available_tables=available_tables,
            )

            if not validation.valid:
                logger.warning(
                    "pipeline | Step 6 failed: invalid SQL",
                    extra={"reason": validation.reason},
                )
                return self._error_result(
                    "sql_validator",
                    f"{validation.reason} {validation.suggestion}",
                )
            logger.info("pipeline | Step 6 complete: SQL valid")
        except Exception as e:
            logger.error(f"pipeline | Step 6 failed: {e}")
            return self._error_result("sql_validator", str(e))

        # ── Step 7: Execute SQL ────────────────────────────────
        try:
            query_result: QueryResult = await connector.execute(
                sql=sql_result.sql,
            )

            if not query_result.succeeded:
                return self._error_result(
                    "sql_executor",
                    f"Query failed: {query_result.error}",
                )
            logger.info(
                "pipeline | Step 7 complete: SQL executed",
                extra={
                    "rows":         query_result.row_count,
                    "execution_ms": query_result.execution_ms,
                },
            )
        except Exception as e:
            logger.error(f"pipeline | Step 7 failed: {e}")
            return self._error_result("sql_executor", str(e))

        # ── Step 8: Interpret + Update Context ─────────────────
        try:
            from app.connectors.databricks.executor.result_parser import (
                get_result_parser,
            )
            parser       = get_result_parser()
            results_text = parser.to_llm_text(query_result)

            interpret = await self._llm.interpret_results(
                query=query,
                sql=sql_result.sql,
                results_text=results_text,
            )

            # Total tokens this query
            total_tokens = (
                sql_result.input_tokens
                + sql_result.output_tokens
                + interpret.input_tokens
                + interpret.output_tokens
            )
            cost = total_tokens * 0.000003  # rough estimate

            # Update Redis context
            await self._context.update_state(
                session_id=session_id,
                active_tables=tables_used,
                last_intent=" ".join(intent.metrics) if intent else query,
                token_delta=total_tokens,
                cost_delta=cost,
            )
            await self._context.add_turn(
                session_id, "user", query
            )
            await self._context.add_turn(
                session_id, "assistant", interpret.insight
            )

            # Token budget check
            budget = await self._context.track_tokens(
                user_id=user_id,
                session_id=session_id,
                tokens=total_tokens,
                cost=cost,
            )

            logger.info("pipeline | Step 8 complete: context updated")

        except Exception as e:
            logger.error(f"pipeline | Step 8 failed: {e}")
            interpret = None
            budget    = {}

        execution_ms = int((time.monotonic() - start) * 1000)

        return PipelineResult(
            answer=interpret.insight if interpret else "",
            sql=sql_result.sql,
            rows=query_result.rows[:100],
            columns=query_result.columns,
            row_count=query_result.row_count,
            tables_used=tables_used,
            token_usage=budget,
            context_summary=session_state.get("last_intent", ""),
            execution_ms=execution_ms,
        )

    def _error_result(
        self,
        step: str,
        error: str,
    ) -> PipelineResult:
        logger.error(
            "pipeline | Failed",
            extra={"step": step, "error": error},
        )
        return PipelineResult(
            error=error,
            failed_step=step,
        )


# Singleton
_pipeline: Pipeline | None = None


def get_pipeline() -> Pipeline:
    global _pipeline
    if _pipeline is None:
        _pipeline = Pipeline()
    return _pipeline