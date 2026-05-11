"""Wiring helpers shared by the SRA and SIA pipelines."""

from __future__ import annotations

import httpx

from sia_ingestion.auth.token_manager import TokenManager
from sia_ingestion.clients.sia import SiaClient
from sia_ingestion.clients.sra import SraClient
from sia_ingestion.config.models import AppConfig
from sia_ingestion.secrets.base import SecretProvider


def build_sra_client(cfg: AppConfig, secrets: SecretProvider) -> SraClient:
    if cfg.source.source != "sra":
        raise ValueError("build_sra_client requires source=sra config")
    auth_http = httpx.Client(timeout=httpx.Timeout(cfg.http.timeout_seconds))
    tm = TokenManager(
        token_url=str(cfg.auth.token_url),
        client_id=secrets.get(cfg.source.secret_keys.client_id),
        client_secret=secrets.get(cfg.source.secret_keys.client_secret),
        audience=str(cfg.source.audience),
        http_client=auth_http,
        refresh_skew_seconds=cfg.auth.refresh_skew_seconds,
    )
    return SraClient(
        base_url=str(cfg.source.base_url),
        token_manager=tm,
        http_cfg=cfg.http,
    )


def build_sia_client(cfg: AppConfig, secrets: SecretProvider) -> SiaClient:
    if cfg.source.source != "sia":
        raise ValueError("build_sia_client requires source=sia config")
    auth_http = httpx.Client(timeout=httpx.Timeout(cfg.http.timeout_seconds))
    tm = TokenManager(
        token_url=str(cfg.auth.token_url),
        client_id=secrets.get(cfg.source.secret_keys.client_id),
        client_secret=secrets.get(cfg.source.secret_keys.client_secret),
        audience=str(cfg.source.audience),
        http_client=auth_http,
        refresh_skew_seconds=cfg.auth.refresh_skew_seconds,
    )
    return SiaClient(
        base_url=str(cfg.source.base_url),
        token_manager=tm,
        http_cfg=cfg.http,
    )
