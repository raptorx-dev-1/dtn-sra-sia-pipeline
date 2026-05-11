from __future__ import annotations

import base64
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest
import respx

from sia_ingestion.auth.token_manager import TokenManager

TOKEN_URL = "https://api.auth.dtn.com/v1/tokens/authorize"


def _make_jwt(payload: dict | None = None) -> str:
    """Build a fake non-signed JWT good enough for our claim decoder."""
    header = base64.urlsafe_b64encode(json.dumps({"alg": "none", "typ": "JWT"}).encode()).rstrip(b"=").decode()
    body = base64.urlsafe_b64encode(json.dumps(payload or {"rps": "10"}).encode()).rstrip(b"=").decode()
    return f"{header}.{body}.signature"


def _build_tm(http_client: httpx.Client, *, skew: int = 15) -> TokenManager:
    return TokenManager(
        token_url=TOKEN_URL,
        client_id="cid",
        client_secret="csec",
        audience="https://sra.dtn.com/v1",
        http_client=http_client,
        refresh_skew_seconds=skew,
    )


@respx.mock
def test_cold_fetch_then_cached_returns_same_token():
    route = respx.post(TOKEN_URL).mock(
        return_value=httpx.Response(200, json={"access_token": _make_jwt(), "expires_in": 3600})
    )
    with httpx.Client() as http:
        tm = _build_tm(http)
        t1 = tm.bearer()
        t2 = tm.bearer()
        assert t1 == t2
        assert route.call_count == 1


@respx.mock
def test_refresh_after_skew():
    tokens = iter([_make_jwt({"n": "first"}), _make_jwt({"n": "second"})])
    respx.post(TOKEN_URL).mock(
        side_effect=lambda req: httpx.Response(
            200, json={"access_token": next(tokens), "expires_in": 1}  # 1s -> clamped to 1
        )
    )
    with httpx.Client() as http:
        tm = _build_tm(http)
        first = tm.bearer()
        time.sleep(1.1)
        second = tm.bearer()
        assert first != second


@respx.mock
def test_force_refresh_bypasses_cache():
    tokens = iter([_make_jwt({"n": "a"}), _make_jwt({"n": "b"})])
    respx.post(TOKEN_URL).mock(
        side_effect=lambda req: httpx.Response(
            200, json={"access_token": next(tokens), "expires_in": 3600}
        )
    )
    with httpx.Client() as http:
        tm = _build_tm(http)
        a = tm.bearer()
        b = tm.force_refresh()
        assert a != b


@respx.mock
def test_concurrent_bearer_calls_only_fetch_once():
    route = respx.post(TOKEN_URL).mock(
        return_value=httpx.Response(200, json={"access_token": _make_jwt(), "expires_in": 3600})
    )
    with httpx.Client() as http:
        tm = _build_tm(http)
        gate = threading.Event()

        def caller() -> str:
            gate.wait()
            return tm.bearer()

        with ThreadPoolExecutor(max_workers=8) as pool:
            futures = [pool.submit(caller) for _ in range(8)]
            gate.set()
            results = [f.result() for f in futures]
        assert all(r == results[0] for r in results)
        assert route.call_count == 1


@respx.mock
def test_short_ttl_clamped_to_60s():
    """When expires_in <= 120s the cache window must clamp to <= 60s."""
    route = respx.post(TOKEN_URL).mock(
        return_value=httpx.Response(200, json={"access_token": _make_jwt(), "expires_in": 90})
    )
    with httpx.Client() as http:
        tm = _build_tm(http)
        tm.bearer()
        cached = tm._cached
        assert cached is not None
        # Should expire within 60s
        assert cached.expires_at_monotonic - time.monotonic() <= 60.5
        assert route.call_count == 1


@respx.mock
def test_missing_access_token_raises():
    respx.post(TOKEN_URL).mock(return_value=httpx.Response(200, json={"expires_in": 3600}))
    with httpx.Client() as http:
        tm = _build_tm(http)
        with pytest.raises(RuntimeError, match="missing access_token"):
            tm.bearer()


@respx.mock
def test_auth_server_5xx_propagates():
    respx.post(TOKEN_URL).mock(return_value=httpx.Response(500, text="boom"))
    with httpx.Client() as http:
        tm = _build_tm(http)
        with pytest.raises(httpx.HTTPStatusError):
            tm.bearer()
