"""
Context OS MCP Server — Production Grade
Single server. All tools. One port (8001).

Architecture:
→ FastAPI handles HTTP, auth middleware, health
→ MCP SDK handles protocol, tool routing, SSE
→ Our existing services handle business logic

Auth flow:
→ Client must have JWT (from POST /api/v1/auth/login
  OR from Azure Entra ID)
→ Every request validates JWT before any tool runs
→ RBAC checks which tools each role can call

Tools exposed:
→ retrieve_md          get schema + knowledge context
→ execute_sql          run SQL on any connector
→ search_schema        semantic search over schemas
→ search_graph         knowledge graph traversal
→ validate_sql         three-layer SQL validation
→ get_session_context  load Redis session state
→ update_session       save turn results to Redis
→ get_token_budget     check remaining budget
"""

import json
import logging
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, Request, HTTPException, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from mcp.server import Server
from mcp.server.sse import SseServerTransport
from mcp.types import (
    CallToolResult,
    ListToolsResult,
    TextContent,
    Tool,
)

from app.config import get_settings
from app.database import enable_pgvector, get_db_context
from app.mcp.auth import validate_token, check_tool_permission
from app.mcp.rate_limiter import check_rate_limit
from app.utils.logging import setup_logging

# Tool handlers
from app.mcp.tools.retrieve_md import retrieve_md
from app.mcp.tools.execute_sql import execute_sql
from app.mcp.tools.search_schema import search_schema
from app.mcp.tools.search_graph import search_graph
from app.mcp.tools.validate_sql import validate_sql
from app.mcp.tools.get_session_context import get_session_context
from app.mcp.tools.update_session import update_session
from app.mcp.tools.get_token_budget import get_token_budget

logger   = logging.getLogger(__name__)
settings = get_settings()

# ── Tool Registry ─────────────────────────────────────────────

TOOLS = [
    Tool(
        name="retrieve_md",
        description=(
            "Retrieve relevant schema and knowledge context "
            "for a user query. Returns MD file contents "
            "containing table schemas and business knowledge. "
            "ALWAYS call this first before generating SQL."
        ),
        inputSchema={
            "type": "object",
            "properties": {
                "query": {
                    "type":        "string",
                    "description": "The user natural language question",
                },
                "session_id": {
                    "type":        "string",
                    "description": "Unique session identifier",
                },
                "connector_id": {
                    "type":        "string",
                    "description": "Which data source to search",
                },
            },
            "required": ["query", "session_id"],
        },
    ),
    Tool(
        name="execute_sql",
        description=(
            "Execute a SQL query against a registered data source. "
            "Supports Databricks (SparkSQL), Snowflake, "
            "Microsoft Fabric (T-SQL), and PostgreSQL. "
            "Always call validate_sql first."
        ),
        inputSchema={
            "type": "object",
            "properties": {
                "sql": {
                    "type":        "string",
                    "description": "The SQL query to execute",
                },
                "connector_id": {
                    "type":        "string",
                    "description": "Which connector to use",
                },
                "session_id": {
                    "type":        "string",
                    "description": "Session ID for audit logging",
                },
            },
            "required": ["sql", "connector_id"],
        },
    ),
    Tool(
        name="search_schema",
        description=(
            "Semantic search over indexed table schemas. "
            "Returns most relevant tables with similarity "
            "scores and CREATE TABLE definitions."
        ),
        inputSchema={
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                },
                "connector_id": {
                    "type": "string",
                },
                "limit": {
                    "type":    "integer",
                    "default": 5,
                },
            },
            "required": ["query", "connector_id"],
        },
    ),
    Tool(
        name="search_graph",
        description=(
            "Search the knowledge graph for concepts "
            "related to the user query. Returns linked "
            "tables and business term definitions."
        ),
        inputSchema={
            "type": "object",
            "properties": {
                "entities": {
                    "type":        "array",
                    "items":       {"type": "string"},
                    "description": "Business entities from the query",
                },
                "filters": {
                    "type":        "object",
                    "description": "Additional filter context",
                },
                "max_results": {
                    "type":    "integer",
                    "default": 10,
                },
            },
            "required": ["entities"],
        },
    ),
    Tool(
        name="validate_sql",
        description=(
            "Validate SQL before execution. "
            "Checks syntax, schema grounding, and safety. "
            "Call this before execute_sql."
        ),
        inputSchema={
            "type": "object",
            "properties": {
                "sql": {
                    "type": "string",
                },
                "connector_id": {
                    "type": "string",
                },
            },
            "required": ["sql", "connector_id"],
        },
    ),
    Tool(
        name="get_session_context",
        description=(
            "Load current conversation session state. "
            "Returns active tables, filters, and recent turns."
        ),
        inputSchema={
            "type": "object",
            "properties": {
                "session_id": {
                    "type": "string",
                },
            },
            "required": ["session_id"],
        },
    ),
    Tool(
        name="update_session",
        description=(
            "Save query results back to session memory. "
            "Call after every successful query execution."
        ),
        inputSchema={
            "type": "object",
            "properties": {
                "session_id": {
                    "type": "string",
                },
                "tables_used": {
                    "type":  "array",
                    "items": {"type": "string"},
                },
                "filters": {
                    "type": "object",
                },
                "user_message": {
                    "type": "string",
                },
                "assistant_response": {
                    "type": "string",
                },
                "tokens_used": {
                    "type": "integer",
                },
                "last_intent": {
                    "type": "string",
                },
            },
            "required": ["session_id"],
        },
    ),
    Tool(
        name="get_token_budget",
        description=(
            "Check remaining token budget for current user. "
            "Returns alert=true when over 90% used."
        ),
        inputSchema={
            "type": "object",
            "properties": {
                "session_id": {
                    "type": "string",
                },
            },
            "required": ["session_id"],
        },
    ),
]

# Tool name → handler mapping
TOOL_HANDLERS = {
    "retrieve_md":         retrieve_md,
    "execute_sql":         execute_sql,
    "search_schema":       search_schema,
    "search_graph":        search_graph,
    "validate_sql":        validate_sql,
    "get_session_context": get_session_context,
    "update_session":      update_session,
    "get_token_budget":    get_token_budget,
}

# Tools that need DB session
NEEDS_DB = {
    "retrieve_md",
    "search_schema",
}

# Tools that are stateless (no DB, no Redis)
STATELESS_TOOLS = {
    "execute_sql",
    "validate_sql",
    "search_graph",
}

# ── MCP Server Instance ───────────────────────────────────────

mcp = Server("context-os-v1")


@mcp.list_tools()
async def list_tools() -> ListToolsResult:
    return ListToolsResult(tools=TOOLS)


@mcp.call_tool()
async def call_tool(
    name: str,
    arguments: dict[str, Any],
) -> CallToolResult:
    """
    Central tool dispatcher.
    Applies rate limiting and RBAC before every call.
    Routes to correct handler.
    Returns consistent response format.
    """
    # Get user context attached by auth middleware
    user_context = getattr(
        _current_request.get(),
        "state",
        None,
    )
    user_context = (
        getattr(user_context, "user_context", None)
        if user_context
        else None
    ) or {
        "user_id": "unknown",
        "org_id":  "unknown",
        "roles":   [],
    }

    logger.info(
        "mcp.server | Tool called",
        extra={
            "tool":    name,
            "user_id": user_context.get("user_id"),
        },
    )

    try:
        # RBAC check
        check_tool_permission(user_context, name)

        # Rate limit check
        await check_rate_limit(
            user_id=user_context.get("user_id", "unknown"),
            tool_name=name,
        )

        # Get handler
        handler = TOOL_HANDLERS.get(name)
        if not handler:
            raise ValueError(f"Unknown tool: {name}")

        # Execute with or without DB
        if name in NEEDS_DB:
            async with get_db_context() as db:
                result = await handler(db, arguments, user_context)
        elif name in STATELESS_TOOLS:
            result = await handler(arguments, user_context)
        else:
            result = await handler(arguments, user_context)

        return CallToolResult(
            content=[
                TextContent(
                    type="text",
                    text=json.dumps(result, default=str, indent=2),
                )
            ],
            isError=False,
        )

    except ValueError as e:
        # Expected errors — clear message to client
        logger.warning(
            "mcp.server | Tool validation error",
            extra={"tool": name, "error": str(e)},
        )
        return CallToolResult(
            content=[
                TextContent(
                    type="text",
                    text=json.dumps({
                        "error":   "validation_error",
                        "message": str(e),
                    }),
                )
            ],
            isError=True,
        )

    except Exception as e:
        # Unexpected errors — log full trace, safe message to client
        logger.error(
            "mcp.server | Tool unexpected error",
            extra={"tool": name, "error": str(e)},
            exc_info=True,
        )
        return CallToolResult(
            content=[
                TextContent(
                    type="text",
                    text=json.dumps({
                        "error":   "internal_error",
                        "message": "An error occurred. Please try again.",
                        "hint":    "If this persists contact support.",
                    }),
                )
            ],
            isError=True,
        )


# ── Request Context ───────────────────────────────────────────

from contextvars import ContextVar
_current_request: ContextVar = ContextVar("current_request")


# ── FastAPI App ───────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    setup_logging()
    logger.info(
        "mcp.server | Starting Context OS MCP Server",
        extra={"port": settings.MCP_SERVER1_PORT},
    )

    async with get_db_context() as db:
        await enable_pgvector(db)

    logger.info(
        "mcp.server | Ready — %d tools registered",
        len(TOOLS),
    )
    yield
    logger.info("mcp.server | Shutting down")


fastapi_app = FastAPI(
    title="Context OS MCP Server",
    version="1.0.0",
    description=(
        "Production MCP server for Context OS. "
        "Exposes enterprise data analytics tools "
        "to AI clients via MCP protocol."
    ),
    docs_url="/docs" if True else None,
    lifespan=lifespan,
)

fastapi_app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.ALLOWED_ORIGINS,
    allow_credentials=True,
    allow_methods=["GET", "POST"],
    allow_headers=["*"],
)


# ── Auth Middleware ───────────────────────────────────────────

@fastapi_app.middleware("http")
async def auth_middleware(request: Request, call_next):
    """
    Validates JWT before every MCP request.
    Skips auth for health check and docs.
    Attaches user context to request.state.
    """
    skip_paths = {"/health", "/docs", "/openapi.json"}
    if request.url.path in skip_paths:
        return await call_next(request)

    # Extract token
    auth_header = request.headers.get("Authorization", "")
    if not auth_header.startswith("Bearer "):
        return JSONResponse(
            status_code=status.HTTP_401_UNAUTHORIZED,
            content={
                "error":     "authentication_required",
                "message":   (
                    "You must authenticate before using Context OS. "
                    "Step 1: POST /api/v1/auth/login with email + password "
                    "to get an access token. "
                    "Step 2: Include token as: "
                    "Authorization: Bearer <access_token>"
                ),
                "login_url": "/api/v1/auth/login",
            },
            headers={"WWW-Authenticate": "Bearer"},
        )

    token = auth_header.split(" ")[1]

    try:
        user_context = await validate_token(token)
        request.state.user_context = user_context
        _current_request.set(request)

        logger.debug(
            "mcp.server | Authenticated",
            extra={
                "user_id": user_context.get("user_id"),
                "path":    request.url.path,
            },
        )

    except ValueError as e:
        return JSONResponse(
            status_code=status.HTTP_401_UNAUTHORIZED,
            content={
                "error":     "invalid_token",
                "message":   str(e),
                "hint":      (
                    "Token may be expired. "
                    "POST /api/v1/auth/refresh with your refresh_token."
                ),
            },
            headers={"WWW-Authenticate": "Bearer"},
        )

    return await call_next(request)


# ── MCP Transport ─────────────────────────────────────────────

transport = SseServerTransport("/mcp/messages")


@fastapi_app.get("/mcp/sse")
async def mcp_sse(request: Request):
    """
    SSE endpoint — MCP clients connect here.
    Auth middleware validates token before this runs.
    """
    async with transport.connect_sse(
        request.scope,
        request.receive,
        request._send,
    ) as streams:
        await mcp.run(
            streams[0],
            streams[1],
            mcp.create_initialization_options(),
        )


@fastapi_app.post("/mcp/messages")
async def mcp_messages(request: Request):
    """Message posting endpoint for MCP protocol."""
    await transport.handle_post_message(
        request.scope,
        request.receive,
        request._send,
    )


# ── Health + Info Endpoints ───────────────────────────────────

@fastapi_app.get("/health")
async def health():
    """Health check — no auth required."""
    from app.database import check_db_health
    from app.connectors.registry import get_registry

    db_health = await check_db_health()
    registry  = get_registry()

    return {
        "status":     "healthy",
        "server":     "context-os-mcp",
        "version":    settings.APP_VERSION,
        "tools":      len(TOOLS),
        "connectors": len(registry),
        "database":   db_health["status"],
    }


@fastapi_app.get("/tools")
async def list_tools_http():
    """List available tools — no auth required for discovery."""
    return {
        "tools": [
            {
                "name":        t.name,
                "description": t.description,
                "required":    t.inputSchema.get("required", []),
            }
            for t in TOOLS
        ]
    }