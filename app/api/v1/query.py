"""
Query API — POST /query endpoint.
Receives user question, runs pipeline, returns answer.
"""

import logging
import uuid

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_db, get_current_user_id
from app.core.pipeline import get_pipeline

logger = logging.getLogger(__name__)
router = APIRouter()


class QueryRequest(BaseModel):
    query:        str
    session_id:   str | None = None
    connector_id: str


class QueryResponse(BaseModel):
    answer:          str
    sql:             str
    rows:            list[dict]
    columns:         list[str]
    row_count:       int
    tables_used:     list[str]
    token_usage:     dict
    context_summary: str
    execution_ms:    int
    error:           str | None = None


@router.post("", response_model=QueryResponse)
async def query(
    request: QueryRequest,
    db: AsyncSession = Depends(get_db),
    user_id: str = Depends(get_current_user_id),
):
    """
    Main query endpoint.

    1. Receives NL query + connector_id
    2. Creates session if needed
    3. Runs 8-step pipeline
    4. Returns answer + SQL + results
    """
    session_id = request.session_id or str(uuid.uuid4())

    pipeline = get_pipeline()

    result = await pipeline.process(
        db=db,
        query=request.query,
        session_id=session_id,
        user_id=user_id,
        connector_id=request.connector_id,
    )

    if result.failed_step in ("schema_resolver", "sql_executor"):
        raise HTTPException(
            status_code=422,
            detail=result.error,
        )

    return QueryResponse(
        answer=result.answer,
        sql=result.sql,
        rows=result.rows,
        columns=result.columns,
        row_count=result.row_count,
        tables_used=result.tables_used,
        token_usage=result.token_usage,
        context_summary=result.context_summary,
        execution_ms=result.execution_ms,
        error=result.error,
    )