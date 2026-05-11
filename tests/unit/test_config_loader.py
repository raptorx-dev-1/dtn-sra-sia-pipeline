from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from sia_ingestion.config.loader import deep_merge, load_config

REPO_CONF = Path(__file__).parent.parent.parent / "conf"


def test_deep_merge_overlay_wins():
    base = {"a": 1, "b": {"c": 2, "d": 3}, "lst": [1, 2]}
    overlay = {"b": {"c": 20}, "lst": [9]}
    out = deep_merge(base, overlay)
    assert out == {"a": 1, "b": {"c": 20, "d": 3}, "lst": [9]}
    # base is not mutated
    assert base["b"]["c"] == 2 and base["lst"] == [1, 2]


def test_load_sra_dev():
    cfg = load_config(REPO_CONF / "sra.yaml", target="dev")
    assert cfg.unity_catalog.catalog == "sia_dev"  # dev overlay wins
    assert cfg.secrets.provider == "task_params"
    assert cfg.source.source == "sra"
    assert cfg.source.audience.host == "sra.dtn.com"
    assert "predictions" in cfg.source.ingest.pull_endpoints  # type: ignore[attr-defined]


def test_load_sia_prod_uses_databricks_secrets():
    cfg = load_config(REPO_CONF / "sia.yaml", target="prod")
    assert cfg.unity_catalog.catalog == "sia"  # prod overlay
    assert cfg.secrets.provider == "databricks"
    assert cfg.secrets.databricks is not None
    assert cfg.secrets.databricks.scope == "dtn-ingestion-prod"
    assert cfg.source.source == "sia"
    # SIA gets a default lifecycle when omitted
    assert cfg.source.lifecycle is not None
    assert cfg.source.lifecycle.close_after_missed_polls == 3


def test_load_sia_dev_lifecycle_present():
    cfg = load_config(REPO_CONF / "sia.yaml", target="dev")
    assert cfg.source.lifecycle is not None


def test_databricks_provider_requires_scope(tmp_path: Path):
    # Build an in-memory config that selects databricks provider but omits scope
    import yaml

    base = {
        "unity_catalog": {"catalog": "x"},
        "secrets": {"provider": "databricks"},  # missing databricks.scope
        "auth": {"token_url": "https://example/auth"},
    }
    src = {
        "source": "sra",
        "base_url": "https://sra.example",
        "audience": "https://sra.example",
        "secret_keys": {"client_id": "X", "client_secret": "Y"},
        "schedule": {"cron": "0 0 0 * * ?"},
        "ingest": {},
    }
    (tmp_path / "base.yaml").write_text(yaml.safe_dump(base))
    (tmp_path / "sra.yaml").write_text(yaml.safe_dump(src))
    (tmp_path / "targets").mkdir()
    (tmp_path / "targets" / "dev.yaml").write_text("{}")

    with pytest.raises(ValidationError) as excinfo:
        load_config(tmp_path / "sra.yaml", target="dev")
    assert "secrets.databricks" in str(excinfo.value)
