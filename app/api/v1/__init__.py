from fastapi import APIRouter
from app.api.v1.query import router as query_router
from app.api.v1.connectors import router as connectors_router

router = APIRouter()
router.include_router(query_router, prefix="/query", tags=["query"])
router.include_router(connectors_router, prefix="/connectors", tags=["connectors"])