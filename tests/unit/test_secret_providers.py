from __future__ import annotations

import pytest

from sia_ingestion.config.models import DbSecretsConfig, SecretsConfig
from sia_ingestion.secrets.base import build_provider
from sia_ingestion.secrets.databricks import DatabricksSecretsProvider
from sia_ingestion.secrets.task_params import TaskParamsSecretProvider


def test_task_params_env_first(monkeypatch):
    monkeypatch.setenv("SRA_CLIENT_ID", "from-env")
    p = TaskParamsSecretProvider()
    p.register_argv({"SRA_CLIENT_ID": "from-argv"})
    assert p.get("SRA_CLIENT_ID") == "from-env"


def test_task_params_argv_fallback():
    p = TaskParamsSecretProvider()
    p.register_argv({"SRA_CLIENT_SECRET": "argv-secret"})
    assert p.get("SRA_CLIENT_SECRET") == "argv-secret"


def test_task_params_missing_raises():
    p = TaskParamsSecretProvider()
    with pytest.raises(KeyError):
        p.get("DOES_NOT_EXIST")


def test_register_argv_skips_empty_values():
    p = TaskParamsSecretProvider()
    p.register_argv({"X": "", "Y": "y"})
    assert p.get("Y") == "y"
    with pytest.raises(KeyError):
        p.get("X")


def test_build_provider_dispatch():
    tp = build_provider(SecretsConfig(provider="task_params"))
    assert isinstance(tp, TaskParamsSecretProvider)

    db = build_provider(
        SecretsConfig(provider="databricks", databricks=DbSecretsConfig(scope="my-scope"))
    )
    assert isinstance(db, DatabricksSecretsProvider)
    assert db.scope == "my-scope"


def test_databricks_provider_get_outside_runtime_raises():
    p = DatabricksSecretsProvider(scope="x")
    with pytest.raises(RuntimeError, match="dbutils is not available"):
        p.get("anything")


def test_databricks_provider_requires_nonempty_scope():
    with pytest.raises(ValueError):
        DatabricksSecretsProvider(scope="")
