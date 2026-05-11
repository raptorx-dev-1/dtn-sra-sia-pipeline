"""SecretProvider Protocol and factory.

The provider is selected by `secrets.provider` in YAML config. Application code
depends only on this Protocol — swap providers via config without code changes.
"""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from sia_ingestion.config.models import SecretsConfig


@runtime_checkable
class SecretProvider(Protocol):
    def get(self, key: str) -> str:
        """Return the secret value for `key`. Raises KeyError if not found."""
        ...


def build_provider(cfg: SecretsConfig) -> SecretProvider:
    if cfg.provider == "task_params":
        from sia_ingestion.secrets.task_params import TaskParamsSecretProvider

        return TaskParamsSecretProvider()
    if cfg.provider == "databricks":
        if cfg.databricks is None:  # pragma: no cover — model_validator catches this
            raise ValueError("databricks provider requires `secrets.databricks.scope`")
        from sia_ingestion.secrets.databricks import DatabricksSecretsProvider

        return DatabricksSecretsProvider(scope=cfg.databricks.scope)
    raise ValueError(f"unknown secrets provider: {cfg.provider!r}")
