"""
Service Principal OAuth M2M auth provider.

Production-only authentication provider for Databricks.

Features:
- OAuth Client Credentials Flow
- Automatic refresh
- Refresh-lock protection
- Retry with exponential backoff
- Safe Azure error handling
- Clock-skew protection
"""


import asyncio
import logging
from datetime import datetime, timedelta
from typing import Any

import httpx

from app.connectors.databricks.auth.base import (
    BaseAuthProvider,
    DatabricksCredential,
)
from app.connectors.databricks.config import (
    AuthMode,
    DatabricksConfig,
)
from app.connectors.databricks.exceptions import (
    DatabricksAuthError,
)

logger = logging.getLogger(__name__)

_REFRESH_BUFFER_SECONDS = 300
_CLOCK_SKEW_SECONDS = 60

_AZURE_TOKEN_URL = (
    "https://login.microsoftonline.com/"
    "{tenant_id}/oauth2/v2.0/token"
)

_DATABRICKS_SCOPE = (
    "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d/.default"
)

_RETRYABLE_STATUS_CODES = {
    429,
    500,
    502,
    503,
    504,
}


class ServicePrincipalAuthProvider(BaseAuthProvider):
    """
    Azure AD OAuth Client Credentials authentication.

    Used only in production environments.
    """

    def _init_(self, config: DatabricksConfig):
        self._config = config

        self._token_url = _AZURE_TOKEN_URL.format(
            tenant_id=config.sp_tenant_id
        )

        self._refresh_lock = asyncio.Lock()

        self._timeout = httpx.Timeout(
            connect=5.0,
            read=15.0,
            write=15.0,
            pool=5.0,
        )

        self._cached_credential: DatabricksCredential | None = None

    async def authenticate(self) -> DatabricksCredential:
        """
        Initial authentication.
        """

        logger.info(
            "databricks.auth.sp | acquiring access token",
            extra={
                "host": self._config.host,
            },
        )

        credential = await self._build_credential()

        self._cached_credential = credential

        logger.info(
            "databricks.auth.sp | access token acquired",
            extra={
                "expires_at": credential.expires_at.isoformat()
            },
        )

        return credential

    async def refresh(
        self,
        credential: DatabricksCredential,
    ) -> DatabricksCredential:
        """
        Refresh token with stampede protection.
        """

        async with self._refresh_lock:

            if (
                self._cached_credential
                and await self.validate(self._cached_credential)
            ):
                return self._cached_credential

            logger.info(
                "databricks.auth.sp | refreshing access token"
            )

            refreshed = await self._build_credential()

            self._cached_credential = refreshed

            logger.info(
                "databricks.auth.sp | refresh successful",
                extra={
                    "expires_at": refreshed.expires_at.isoformat()
                },
            )

            return refreshed

    async def validate(
        self,
        credential: DatabricksCredential,
    ) -> bool:
        """
        Lightweight validation.

        Determines if token should be refreshed.
        """

        if credential.expires_at is None:
            return False

        refresh_at = (
            credential.expires_at
            - timedelta(seconds=_REFRESH_BUFFER_SECONDS)
        )

        return datetime.utcnow() < refresh_at

    async def _build_credential(
        self,
    ) -> DatabricksCredential:

        token_data = await self._fetch_token()

        return DatabricksCredential(
            host=self._config.host,
            token=token_data["access_token"],
            auth_mode=AuthMode.SERVICE_PRINCIPAL.value,
            expires_at=token_data["expires_at"],
            scopes=[_DATABRICKS_SCOPE],
        )

    async def _fetch_token(self) -> dict[str, Any]:
        """
        Azure AD client credentials flow.

        Retries transient failures automatically.
        """

        payload = {
            "grant_type": "client_credentials",
            "client_id": self._config.sp_client_id,
            "client_secret": self._config.sp_client_secret,
            "scope": _DATABRICKS_SCOPE,
        }

        max_attempts = 3

        for attempt in range(max_attempts):

            try:

                async with httpx.AsyncClient(
                    timeout=self._timeout,
                    follow_redirects=True,
                ) as client:

                    response = await client.post(
                        self._token_url,
                        data=payload,
                    )

                if response.status_code == 200:

                    try:
                        data = response.json()
                    except Exception as exc:
                        raise DatabricksAuthError(
                            "Azure returned invalid JSON.",
                            cause=exc,
                        )

                    expires_in = int(
                        data.get("expires_in", 3600)
                    )

                    expires_at = (
                        datetime.utcnow()
                        + timedelta(
                            seconds=max(
                                60,
                                expires_in
                                - _CLOCK_SKEW_SECONDS,
                            )
                        )
                    )

                    access_token = data.get(
                        "access_token"
                    )

                    if not access_token:
                        raise DatabricksAuthError(
                            "Azure response missing access_token."
                        )

                    return {
                        "access_token": access_token,
                        "expires_at": expires_at,
                    }

                if response.status_code == 401:
                    raise DatabricksAuthError(
                        "Invalid Service Principal credentials."
                    )

                if response.status_code == 400:

                    try:
                        body = response.json()
                    except Exception:
                        body = {}

                    error = body.get(
                        "error_description",
                        response.text[:300],
                    )

                    raise DatabricksAuthError(
                        f"Azure AD rejected token request: {error}"
                    )

                if response.status_code in _RETRYABLE_STATUS_CODES:

                    if attempt < max_attempts - 1:

                        wait_time = 2 ** attempt

                        logger.warning(
                            "databricks.auth.sp | transient Azure error",
                            extra={
                                "status_code": response.status_code,
                                "retry_in_seconds": wait_time,
                                "attempt": attempt + 1,
                            },
                        )

                        await asyncio.sleep(wait_time)

                        continue

                raise DatabricksAuthError(
                    f"Azure AD returned HTTP {response.status_code}"
                )

            except httpx.ConnectTimeout as exc:

                if attempt < max_attempts - 1:
                    await asyncio.sleep(2 ** attempt)
                    continue

                raise DatabricksAuthError(
                    "Connection timeout while contacting Azure AD.",
                    cause=exc,
                )

            except httpx.ReadTimeout as exc:

                if attempt < max_attempts - 1:
                    await asyncio.sleep(2 ** attempt)
                    continue

                raise DatabricksAuthError(
                    "Read timeout while contacting Azure AD.",
                    cause=exc,
                )

            except httpx.ConnectError as exc:

                if attempt < max_attempts - 1:
                    await asyncio.sleep(2 ** attempt)
                    continue

                raise DatabricksAuthError(
                    "Unable to connect to Azure AD.",
                    cause=exc,
                )

            except httpx.HTTPError as exc:

                if attempt < max_attempts - 1:
                    await asyncio.sleep(2 ** attempt)
                    continue

                raise DatabricksAuthError(
                    "Unexpected HTTP error while fetching token.",
                    cause=exc,
                )

        raise DatabricksAuthError(
            "Failed to acquire Azure AD token after retries."
        )