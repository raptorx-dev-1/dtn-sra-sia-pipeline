"""SecretProvider that reads from process env and (optionally) a CLI argv map.

Lookup order, first hit wins:
  1. `os.environ[key]`
  2. argv map registered via `register_argv(...)` — populated by entrypoints from
     parsed `--client-id` / `--client-secret` flags.
"""

from __future__ import annotations

import os


class TaskParamsSecretProvider:
    """Reads secrets from environment variables, with an optional argv fallback."""

    def __init__(self) -> None:
        self._argv_secrets: dict[str, str] = {}

    def register_argv(self, mapping: dict[str, str]) -> None:
        """Register CLI-supplied secrets keyed by their canonical names."""
        self._argv_secrets.update({k: v for k, v in mapping.items() if v})

    def get(self, key: str) -> str:
        env_value = os.environ.get(key)
        if env_value:
            return env_value
        if key in self._argv_secrets:
            return self._argv_secrets[key]
        raise KeyError(
            f"secret {key!r} not found in env or registered argv (provider=task_params)"
        )
