"""YAML deep-merge loader for the layered configuration tree.

Effective config = deep-merge(base.yaml, <source>.yaml, targets/<target>.yaml).

The source file (sra.yaml or sia.yaml) carries the per-source `ingest` block; the
loader nests it under `source:` before validation so the pydantic root model
accepts a clean discriminated structure.
"""

from __future__ import annotations

from copy import deepcopy
from pathlib import Path
from typing import Any

import yaml

from sia_ingestion.config.models import AppConfig

_SOURCE_KEYS = {
    "source",
    "base_url",
    "audience",
    "secret_keys",
    "schedule",
    "ingest",
    "lifecycle",
}


def _read_yaml(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise FileNotFoundError(f"config file not found: {path}")
    with path.open("r", encoding="utf-8") as fh:
        data = yaml.safe_load(fh) or {}
    if not isinstance(data, dict):
        raise ValueError(f"config file must contain a YAML mapping at the root: {path}")
    return data


def deep_merge(base: dict[str, Any], overlay: dict[str, Any]) -> dict[str, Any]:
    """Recursively merge `overlay` into a copy of `base`. Lists are replaced (not concatenated)."""
    result = deepcopy(base)
    for key, value in overlay.items():
        if (
            key in result
            and isinstance(result[key], dict)
            and isinstance(value, dict)
        ):
            result[key] = deep_merge(result[key], value)
        else:
            result[key] = deepcopy(value)
    return result


def _normalize_source(raw: dict[str, Any]) -> dict[str, Any]:
    """Hoist top-level source keys into a nested `source:` block.

    Accepts both shapes — a file with `source: sra` and friends at the top, or
    one already structured as `source: { source: sra, ... }`.
    """
    if "source" in raw and isinstance(raw["source"], dict):
        # Already nested — leave as-is.
        return raw
    nested: dict[str, Any] = {}
    rest: dict[str, Any] = {}
    for k, v in raw.items():
        if k in _SOURCE_KEYS:
            nested[k] = v
        else:
            rest[k] = v
    if nested:
        rest["source"] = nested
    return rest


def load_config(config_path: str | Path, target: str = "dev") -> AppConfig:
    """Load and merge base + source + target YAMLs into an `AppConfig`.

    `config_path` points to the per-source file (e.g. `conf/sra.yaml`). The loader
    resolves `base.yaml` and `targets/<target>.yaml` relative to that file's
    parent directory.
    """
    source_path = Path(config_path).resolve()
    conf_dir = source_path.parent
    base_path = conf_dir / "base.yaml"
    target_path = conf_dir / "targets" / f"{target}.yaml"

    base_raw = _read_yaml(base_path)
    source_raw = _normalize_source(_read_yaml(source_path))
    target_raw = _read_yaml(target_path) if target_path.is_file() else {}

    merged = deep_merge(base_raw, source_raw)
    merged = deep_merge(merged, target_raw)

    return AppConfig.model_validate(merged)
