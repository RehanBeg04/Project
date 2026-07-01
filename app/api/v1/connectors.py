"""
Connectors API — register, test, crawl connectors.
"""

import logging
import uuid

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_db
from app.connectors.registry import get_registry
from app.connectors.databricks.connector import DatabricksConnector
from app.connectors.databricks.config import get_databricks_config

logger = logging.getLogger(__name__)
router = APIRouter()


class CrawlResponse(BaseModel):
    connector_id: str
    crawl:        dict
    embedding:    dict


@router.post("/{connector_id}/crawl", response_model=CrawlResponse)
async def bootstrap_crawl(
    connector_id: str,
    db: AsyncSession = Depends(get_db),
):
    """
    Trigger full bootstrap crawl for a Databricks connector.
    Crawls schemas → embeds → stores in pgvector.
    Call once after registering connector.
    """
    try:
        registry  = get_registry()
        connector = registry.get(connector_id)
    except KeyError:
        raise HTTPException(
            status_code=404,
            detail=f"Connector '{connector_id}' not found.",
        )

    if not isinstance(connector, DatabricksConnector):
        raise HTTPException(
            status_code=400,
            detail="Bootstrap crawl only supported for Databricks connectors.",
        )

    connector_uuid = uuid.UUID(connector_id)
    result = await connector.bootstrap_crawl(
        db=db,
        connector_uuid=connector_uuid,
    )

    return CrawlResponse(
        connector_id=connector_id,
        crawl=result["crawl"],
        embedding=result["embedding"],
    )


@router.post("/{connector_id}/test")
async def test_connector(connector_id: str):
    """Test if connector can reach data source."""
    try:
        registry  = get_registry()
        connector = registry.get(connector_id)
    except KeyError:
        raise HTTPException(
            status_code=404,
            detail=f"Connector '{connector_id}' not found.",
        )

    health = await connector.test_connection()
    return {
        "connector_id": connector_id,
        "status":       health.status.value,
        "latency_ms":   health.latency_ms,
        "error":        health.error,
    }