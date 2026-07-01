"""
PAT Authentication Provider.

Development / local environments only.

Responsibilities:
- Validate PAT
- Revalidate PAT
- Never refresh PAT
- Return normalized credential object
"""


import logging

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

_USER_ENDPOINT = "/api/2.0/preview/scim/v2/Me"


class PATAuthProvider(BaseAuthProvider):

    def __init__(self, config: DatabricksConfig):
        self._config = config

        self._timeout = httpx.Timeout(
            connect=5.0,
            read=10.0,
            write=10.0,
            pool=5.0,
        )

    async def authenticate(self) -> DatabricksCredential:
        """
        Validate PAT token.

        PAT tokens do not refresh.
        """

        logger.info(
            "databricks.auth.pat | validating token",
            extra={
                "host": self._config.host,
            },
        )

        await self._validate_token(
            self._config.host,
            self._config.pat_token,
        )

        logger.info(
            "databricks.auth.pat | validation successful"
        )

        return DatabricksCredential(
            host=self._config.host,
            token=self._config.pat_token,
            auth_mode=AuthMode.PAT,
            expires_at=None,
        )

    async def refresh(
        self,
        credential: DatabricksCredential,
    ) -> DatabricksCredential:
        """
        PAT cannot be refreshed.

        Revalidate existing token.
        """

        logger.info(
            "databricks.auth.pat | revalidating token"
        )

        await self._validate_token(
            credential.host,
            credential.token,
        )

        return credential

    async def validate(
        self,
        credential: DatabricksCredential,
    ) -> bool:

        try:
            await self._validate_token(
                credential.host,
                credential.token,
            )
            return True

        except DatabricksAuthError:
            return False

    async def _validate_token(
        self,
        host: str,
        token: str,
    ) -> None:

        headers = {
            "Authorization": f"Bearer {token}",
        }

        try:

            async with httpx.AsyncClient(
                timeout=self._timeout,
                follow_redirects=True,
            ) as client:

                response = await client.get(
                    f"{host}{_USER_ENDPOINT}",
                    headers=headers,
                )

                print(response.json())

            if response.status_code == 200:
                return

            if response.status_code == 401:
                raise DatabricksAuthError(
                    "PAT token is invalid or revoked."
                )

            if response.status_code == 403:
                raise DatabricksAuthError(
                    "PAT token authenticated but lacks required workspace permissions."
                )
            raise DatabricksAuthError(
                f"""
                Databricks PAT validation failed.

                Status: {response.status_code}

                URL: {host}{_USER_ENDPOINT}

                Response:
                {response}
                """
            )
       

            

        except httpx.ConnectTimeout as exc:
            raise DatabricksAuthError(
                "Connection timeout while validating PAT.",
                cause=exc,
            )

        except httpx.ReadTimeout as exc:
            raise DatabricksAuthError(
                "Read timeout while validating PAT.",
                cause=exc,
            )

        except httpx.ConnectError as exc:
            raise DatabricksAuthError(
                "Unable to connect to Databricks workspace.",
                cause=exc,
            )

        except httpx.HTTPError as exc:
            raise DatabricksAuthError(
                "HTTP failure during PAT validation.",
                cause=exc,
            )