"""Shared CLI plumbing for entrypoints."""

from __future__ import annotations

import argparse
import os

from sia_ingestion.config.loader import load_config
from sia_ingestion.config.models import AppConfig
from sia_ingestion.observability.logging import configure_logging
from sia_ingestion.secrets.base import SecretProvider, build_provider
from sia_ingestion.secrets.task_params import TaskParamsSecretProvider
from sia_ingestion.utils.time import new_run_id


def base_arg_parser(prog: str) -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog=prog)
    p.add_argument("--config", required=True, help="Path to per-source YAML (sra.yaml or sia.yaml)")
    p.add_argument("--target", default=os.environ.get("DAB_TARGET", "dev"))
    p.add_argument("--run-id", default=None, help="ULID for this job run; minted if omitted")
    p.add_argument("--client-id", default=None, help="OAuth client_id (task_params provider only)")
    p.add_argument(
        "--client-secret", default=None, help="OAuth client_secret (task_params provider only)"
    )
    return p


def bootstrap(args: argparse.Namespace) -> tuple[AppConfig, SecretProvider, str]:
    cfg = load_config(args.config, target=args.target)
    configure_logging(cfg.observability.log_level)
    provider = build_provider(cfg.secrets)
    if isinstance(provider, TaskParamsSecretProvider) and (args.client_id or args.client_secret):
        provider.register_argv(
            {
                cfg.source.secret_keys.client_id: args.client_id or "",
                cfg.source.secret_keys.client_secret: args.client_secret or "",
            }
        )
    run_id = args.run_id or os.environ.get("RUN_ID") or new_run_id()
    return cfg, provider, run_id
