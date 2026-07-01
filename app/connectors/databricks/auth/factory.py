"""
Authentication Provider Factory.

Single source of truth for selecting the Databricks
authentication implementation.

Supported:

ENV=dev
    -> PATAuthProvider

ENV=prod
    -> ServicePrincipalAuthProvider
"""



import logging

from app.connectors.databricks.auth.base import BaseAuthProvider
from app.connectors.databricks.auth.pat import PATAuthProvider
from app.connectors.databricks.auth.service_principal import (
    ServicePrincipalAuthProvider,
)
from app.connectors.databricks.config import (
    AuthMode,
    DatabricksConfig,
)
from app.connectors.databricks.exceptions import (
    DatabricksConfigError,
)

logger = logging.getLogger(__name__)


def create_auth_provider(
    config: DatabricksConfig,
) -> BaseAuthProvider:
    """
    Create authentication provider.

    Rules:

    ENV=dev
        -> PAT

    ENV=prod
        -> Service Principal

    No fallback is ever allowed.
    """


    logger.info(
        "databricks.auth.factory | selecting auth provider",
        extra={
            "auth_mode": config.auth_mode.value,
            "environment": config.env,
            "host": config.host,
        },
    )

    if config.auth_mode == AuthMode.PAT:

        logger.info(
            "databricks.auth.factory | PAT provider selected"
        )

        return PATAuthProvider(config)

    if config.auth_mode == AuthMode.SERVICE_PRINCIPAL:

        logger.info(
            "databricks.auth.factory | Service Principal provider selected"
        )

        return ServicePrincipalAuthProvider(config)

    raise DatabricksConfigError(
        f"Unsupported auth mode: {config.auth_mode}"
    )