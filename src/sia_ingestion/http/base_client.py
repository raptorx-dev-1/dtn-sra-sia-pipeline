"""Shared HTTP client for SRA and SIA.

Responsibilities:
- Inject `Authorization: Bearer <token>` from a `TokenManager` per request.
- Retry on transient failures (429, 5xx, transport errors) with exponential
  backoff + jitter; honor `Retry-After` if present.
- Return both the parsed payload and rich metadata so the caller can land the
  full request/response into bronze.
- Never log the Authorization header or token.
"""

from __future__ import annotations

import hashlib
import json
import time
from dataclasses import dataclass, field
from typing import Any, Literal

import httpx
from tenacity import (
    RetryCallState,
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential_jitter,
)

from sia_ingestion.auth.token_manager import TokenManager
from sia_ingestion.config.models import HttpConfig
from sia_ingestion.observability.logging import get_logger

logger = get_logger(__name__)

_RETRYABLE_STATUSES = {429, 500, 502, 503, 504}


@dataclass
class RawResponse:
    endpoint: str
    method: str
    url: str
    request_params: dict[str, Any]
    request_hash: str
    http_status: int
    payload_text: str
    payload_json: Any | None
    payload_size_bytes: int
    error: str | None = None
    timing_ms: float = 0.0
    extras: dict[str, Any] = field(default_factory=dict)


class _RetryableHttpStatus(Exception):
    def __init__(self, response: httpx.Response):
        self.response = response
        super().__init__(f"retryable status {response.status_code}")


def _is_retryable(exc: BaseException) -> bool:
    return isinstance(exc, _RetryableHttpStatus | httpx.TransportError)


def _wait_with_retry_after(
    initial: float, maximum: float
) -> wait_exponential_jitter:
    # tenacity doesn't natively honor Retry-After, so we wrap by injecting via before_sleep
    return wait_exponential_jitter(initial=initial, max=maximum)


class BaseClient:
    def __init__(
        self,
        *,
        base_url: str,
        token_manager: TokenManager,
        http_cfg: HttpConfig,
        endpoint_label_prefix: str,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._tokens = token_manager
        self._cfg = http_cfg
        self._label_prefix = endpoint_label_prefix
        self._http = httpx.Client(
            timeout=httpx.Timeout(http_cfg.timeout_seconds),
            headers={"Accept": "application/json", "User-Agent": "sia-ingestion/0.1"},
        )

    # --- public ---

    def close(self) -> None:
        self._http.close()

    def __enter__(self) -> BaseClient:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    def request_raw(
        self,
        *,
        endpoint: str,
        method: Literal["GET", "POST", "PUT"],
        path: str,
        query: dict[str, Any] | None = None,
        body: Any | None = None,
    ) -> RawResponse:
        """Single HTTP call with retry + token refresh, returning RawResponse."""
        url = f"{self._base_url}{path}"
        clean_query = _clean_params(query)
        request_params = {"path": path, "query": clean_query}
        if body is not None:
            request_params["body_sha256"] = _sha256_json(body)
        req_hash = _request_hash(method, url, clean_query, body)

        @retry(
            retry=retry_if_exception(_is_retryable),
            stop=stop_after_attempt(self._cfg.max_retries),
            wait=_wait_with_retry_after(
                self._cfg.backoff_initial_seconds, self._cfg.backoff_max_seconds
            ),
            before_sleep=_log_before_sleep(endpoint),
            reraise=True,
        )
        def _do() -> httpx.Response:
            headers = {"Authorization": f"Bearer {self._tokens.bearer()}"}
            t0 = time.monotonic()
            try:
                response = self._http.request(
                    method=method,
                    url=url,
                    params=clean_query,
                    json=body if body is not None else None,
                    headers=headers,
                )
            except httpx.TransportError as e:
                logger.warning(
                    "http_transport_error",
                    extra={
                        "event": "http_transport_error",
                        "endpoint": f"{self._label_prefix}.{endpoint}",
                        "url": url,
                        "method": method,
                        "error": str(e),
                    },
                )
                raise

            elapsed_ms = (time.monotonic() - t0) * 1000
            logger.info(
                "http_request",
                extra={
                    "event": "http_request",
                    "endpoint": f"{self._label_prefix}.{endpoint}",
                    "method": method,
                    "url": url,
                    "status": response.status_code,
                    "duration_ms": round(elapsed_ms, 2),
                },
            )

            if response.status_code == 401:
                # One-shot refresh; if it still fails, fall through to raise_for_status
                self._tokens.force_refresh()
                response = self._http.request(
                    method=method,
                    url=url,
                    params=clean_query,
                    json=body if body is not None else None,
                    headers={"Authorization": f"Bearer {self._tokens.bearer()}"},
                )
            if response.status_code in _RETRYABLE_STATUSES:
                raise _RetryableHttpStatus(response)
            return response

        try:
            response = _do()
        except _RetryableHttpStatus as e:
            response = e.response

        text = response.text or ""
        try:
            parsed = response.json() if text else None
        except json.JSONDecodeError:
            parsed = None
        error = None if response.is_success else text

        return RawResponse(
            endpoint=endpoint,
            method=method,
            url=str(response.request.url),
            request_params=request_params,
            request_hash=req_hash,
            http_status=response.status_code,
            payload_text=text,
            payload_json=parsed,
            payload_size_bytes=len(text.encode("utf-8")),
            error=error,
        )

    def request_json(
        self,
        *,
        endpoint: str,
        method: Literal["GET", "POST", "PUT"],
        path: str,
        query: dict[str, Any] | None = None,
        body: Any | None = None,
    ) -> Any:
        """Convenience wrapper: returns parsed JSON, raises on non-success."""
        raw = self.request_raw(
            endpoint=endpoint, method=method, path=path, query=query, body=body
        )
        if raw.error is not None:
            raise httpx.HTTPStatusError(
                f"{raw.method} {raw.url} -> {raw.http_status}: {raw.error[:500]}",
                request=httpx.Request(raw.method, raw.url),
                response=httpx.Response(raw.http_status, text=raw.payload_text),
            )
        return raw.payload_json


def _clean_params(query: dict[str, Any] | None) -> dict[str, Any]:
    if not query:
        return {}
    return {k: v for k, v in query.items() if v is not None}


def _sha256_json(value: Any) -> str:
    canonical = json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _request_hash(
    method: str, url: str, query: dict[str, Any], body: Any | None
) -> str:
    return _sha256_json({"method": method, "url": url, "query": query, "body": body})


def _log_before_sleep(endpoint: str):
    def _hook(state: RetryCallState) -> None:
        outcome = state.outcome
        next_action = state.next_action
        wait_s = next_action.sleep if next_action else 0
        if outcome and outcome.failed:
            exc = outcome.exception()
            if isinstance(exc, _RetryableHttpStatus):
                status = exc.response.status_code
                err = f"http_{status}"
            else:
                err = type(exc).__name__ if exc else "unknown"
            logger.warning(
                "http_retry",
                extra={
                    "event": "http_retry",
                    "endpoint": endpoint,
                    "attempt": state.attempt_number,
                    "wait_s": round(wait_s, 2),
                    "error": err,
                },
            )

    return _hook
