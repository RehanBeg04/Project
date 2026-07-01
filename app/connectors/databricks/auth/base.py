"""
Base authentication contracts for Databricks.

Every authentication provider must implement this interface.

Goals:
- Hide auth implementation details from the connector layer
- Support PAT and Service Principal authentication
- Support future auth mechanisms
- Prevent accidental token leakage
"""



from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from app.connectors.databricks.config import AuthMode


@dataclass(slots=True)
class DatabricksCredential:
    """
    Normalized credential object used across the connector.

    PAT:
        expires_at = None

    Service Principal:
        expires_at = token expiry time
    """

    host: str
    token: str
    auth_mode: AuthMode
    expires_at: datetime | None = None
    scopes: list[str] = field(default_factory=list)

    def _post_init_(self) -> None:
        if not self.host:
            raise ValueError("Credential host cannot be empty")

        if not self.token:
            raise ValueError("Credential token cannot be empty")

    @property
    def is_expired(self) -> bool:
        """
        PAT tokens have no visible expiry.
        """

        if self.expires_at is None:
            return False

        return datetime.now(timezone.utc) >= self.expires_at

    @property
    def expires_in_seconds(self) -> int | None:
        """
        Remaining lifetime.

        Useful for watchdogs and refresh logic.
        """

        if self.expires_at is None:
            return None

        remaining = (
            self.expires_at -
            datetime.now(timezone.utc)
        ).total_seconds()

        return max(0, int(remaining))

    @property
    def requires_refresh(self) -> bool:
        """
        Generic refresh signal.

        Providers may override with stricter logic.
        """

        return self.is_expired

    @property
    def as_sdk_config(self) -> dict[str, str]:
        """
        Databricks SDK compatible configuration.
        """

        return {
            "host": self.host,
            "token": self.token,
        }

    def masked(self) -> dict[str, Any]:
        """
        Safe representation for logging.
        """

        return {
            "host": self.host,
            "auth_mode": self.auth_mode.value,
            "expires_at": (
                self.expires_at.isoformat()
                if self.expires_at
                else None
            ),
            "token": "*",
        }

    def _repr_(self) -> str:
        """
        Never expose token in logs.
        """

        return (
            "DatabricksCredential("
            f"host='{self.host}', "
            f"auth_mode='{self.auth_mode.value}', "
            f"expires_at='{self.expires_at}', "
            "token='*'"
            ")"
        )


class BaseAuthProvider(ABC):
    """
    Base interface for all Databricks authentication providers.

    Implementations:
    - PATAuthProvider
    - ServicePrincipalAuthProvider

    Future:
    - ManagedIdentityAuthProvider
    - OAuthUserAuthProvider
    """

    @abstractmethod
    async def authenticate(self) -> DatabricksCredential:
        """
        Initial authentication.

        Returns:
            Valid credential

        Raises:
            DatabricksAuthError
        """
        raise NotImplementedError

    @abstractmethod
    async def refresh(
        self,
        credential: DatabricksCredential,
    ) -> DatabricksCredential:
        """
        Refresh credential.

        PAT:
            Revalidate token

        Service Principal:
            Fetch new OAuth token
        """
        raise NotImplementedError

    @abstractmethod
    async def validate(
        self,
        credential: DatabricksCredential,
    ) -> bool:
        """
        Lightweight credential validation.

        Should not trigger refresh.

        Returns:
            True if usable
            False otherwise
        """
        raise NotImplementedError