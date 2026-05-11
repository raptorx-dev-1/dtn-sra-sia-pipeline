"""SecretProvider backed by `dbutils.secrets.get` (KV-backed scope, typically).

`dbutils` is only available inside a Databricks runtime. The import is lazy so
this module is safe to import in local tests; calling `.get()` outside a cluster
will raise.
"""

from __future__ import annotations

from typing import Any


def _resolve_dbutils() -> Any:
    # Try the SDK helper first (works on serverless and classic clusters)
    try:
        from databricks.sdk.runtime import dbutils  # type: ignore[import-not-found]

        return dbutils
    except Exception:
        pass
    # Fallback: notebook environments inject `dbutils` into globals
    g = globals()
    if "dbutils" in g:
        return g["dbutils"]
    raise RuntimeError(
        "dbutils is not available in this runtime; "
        "DatabricksSecretsProvider requires a Databricks cluster context"
    )


class DatabricksSecretsProvider:
    """Reads secrets from a Databricks secret scope via `dbutils.secrets.get`."""

    def __init__(self, scope: str) -> None:
        if not scope:
            raise ValueError("DatabricksSecretsProvider requires a non-empty scope")
        self.scope = scope

    def get(self, key: str) -> str:
        dbutils = _resolve_dbutils()
        value = dbutils.secrets.get(scope=self.scope, key=key)
        if value is None or value == "":
            raise KeyError(f"secret {key!r} not found in scope {self.scope!r}")
        return str(value)
