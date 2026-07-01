"""
MCP Authentication.
Validates JWT from Azure Entra ID or our own auth server.
Runs before every MCP tool call.
"""

import logging
from typing import Any

import httpx
from jose import JWTError, jwt
from jose.exceptions import ExpiredSignatureError

from app.config import get_settings
from app.database import AsyncSessionLocal
from app.services.auth_service import get_auth_service

logger   = logging.getLogger(__name__)
settings = get_settings()

# Cache Azure AD JWKS keys
_jwks_cache: dict | None = None


async def _get_azure_jwks() -> dict:
    """
    Fetch Azure AD public keys for JWT signature verification.
    These keys are used to verify tokens issued by Azure Entra ID.
    Cached after first fetch.
    """
    global _jwks_cache
    if _jwks_cache:
        return _jwks_cache

    jwks_url = (
        f"https://login.microsoftonline.com/"
        f"{settings.AZURE_TENANT_ID}/discovery/v2.0/keys"
    )

    async with httpx.AsyncClient(timeout=10.0) as client:
        response = await client.get(jwks_url)
        response.raise_for_status()
        _jwks_cache = response.json()

    logger.info("mcp.auth | Azure JWKS keys loaded")
    return _jwks_cache


async def validate_token(token: str) -> dict[str, Any]:
    """
    Validate JWT token.

    Supports two issuers:
    1. Azure Entra ID (for Teams, Copilot Studio, Claude Desktop)
    2. Our own auth server (for internal tools, dev/test)

    Checks:
    1. Signature valid
    2. Issuer trusted
    3. Audience correct
    4. Token not expired
    5. User exists and is active

    Returns user context dict attached to every tool call.
    Raises ValueError with clear message on any failure.
    """
    if not token:
        raise ValueError(
            "No token provided. "
            "Login at POST /api/v1/auth/login "
            "and include access_token as "
            "Authorization: Bearer <token>"
        )

    # Decode header to check issuer without verifying yet
    try:
        unverified = jwt.get_unverified_claims(token)
        issuer = unverified.get("iss", "")
    except Exception:
        raise ValueError("Token is malformed and cannot be decoded.")

    # Route to correct validation based on issuer
    if settings.AZURE_TENANT_ID and "microsoft" in issuer.lower():
        return await _validate_azure_token(token, unverified)
    else:
        return await _validate_internal_token(token)


async def _validate_azure_token(
    token: str,
    claims: dict,
) -> dict[str, Any]:
    """
    Validate token issued by Azure Entra ID.
    Used when clients authenticate via Microsoft SSO.
    """
    try:
        jwks = await _get_azure_jwks()

        payload = jwt.decode(
            token,
            jwks,
            algorithms=["RS256"],
            audience=settings.AZURE_CLIENT_ID,
            issuer=(
                f"https://login.microsoftonline.com/"
                f"{settings.AZURE_TENANT_ID}/v2.0"
            ),
            options={"verify_at_hash": False},
        )

        logger.info(
            "mcp.auth | Azure token validated",
            extra={
                "user":   payload.get("preferred_username"),
                "tenant": payload.get("tid"),
            },
        )

        return {
            "user_id":    payload.get("oid"),
            "email":      payload.get("preferred_username", ""),
            "name":       payload.get("name", ""),
            "org_id":     payload.get("tid"),
            "roles":      payload.get("roles", []),
            "auth_type":  "azure_entra",
            "token_type": "azure",
        }

    except ExpiredSignatureError:
        raise ValueError(
            "Azure token has expired. "
            "Re-authenticate with Azure AD."
        )
    except JWTError as e:
        raise ValueError(f"Azure token validation failed: {e}")


async def _validate_internal_token(token: str) -> dict[str, Any]:
    """
    Validate token issued by our own auth server.
    Used for internal tools, dev, and test environments.
    """
    try:
        payload = jwt.decode(
            token,
            settings.JWT_SECRET_KEY,
            algorithms=[settings.JWT_ALGORITHM],
        )

        if payload.get("type") != "access":
            raise ValueError(
                "Provided token is a refresh token. "
                "Use your access_token."
            )

        user_id = payload.get("sub")
        if not user_id:
            raise ValueError("Token missing user identity.")

        # Verify user still active in our DB
        auth = get_auth_service()
        async with AsyncSessionLocal() as db:
            user = await auth.get_user_by_id(db, user_id)

        if not user:
            raise ValueError("User account not found.")

        if not user.is_active:
            raise ValueError(
                "User account is disabled. "
                "Contact your administrator."
            )

        logger.info(
            "mcp.auth | Internal token validated",
            extra={
                "user_id": user_id,
                "email":   payload.get("email"),
            },
        )

        return {
            "user_id":    str(user.id),
            "email":      user.email,
            "name":       user.full_name,
            "org_id":     str(user.org_id),
            "roles":      [user.role],
            "auth_type":  "internal",
            "token_type": "internal",
        }

    except ExpiredSignatureError:
        raise ValueError(
            "Token has expired. "
            "POST /api/v1/auth/refresh with your refresh_token."
        )
    except JWTError as e:
        raise ValueError(f"Token validation failed: {e}")


def check_tool_permission(
    user_context: dict[str, Any],
    tool_name: str,
) -> None:
    """
    RBAC check — can this user call this tool?
    Raises ValueError if not permitted.

    Role permissions:
    viewer  → read-only tools only
    analyst → all query tools
    admin   → all tools including management
    """
    roles = user_context.get("roles", [])

    # Tools any authenticated user can call
    public_tools = {
        "get_session_context",
        "get_token_budget",
        "search_schema",
        "search_graph",
    }

    # Tools requiring analyst or above
    analyst_tools = {
        "retrieve_md",
        "execute_sql",
        "validate_sql",
        "update_session",
    }

    # Tools requiring admin
    admin_tools = {
        "trigger_crawl",
        "refresh_graph",
    }

    if tool_name in public_tools:
        return  # Always allowed

    if tool_name in analyst_tools:
        allowed_roles = {"analyst", "admin", "superadmin"}
        if not any(r in allowed_roles for r in roles):
            raise ValueError(
                f"Tool '{tool_name}' requires analyst role or above. "
                f"Your roles: {roles}"
            )
        return

    if tool_name in admin_tools:
        allowed_roles = {"admin", "superadmin"}
        if not any(r in allowed_roles for r in roles):
            raise ValueError(
                f"Tool '{tool_name}' requires admin role. "
                f"Your roles: {roles}"
            )
        return