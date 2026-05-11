from __future__ import annotations

import httpx
import pytest
import respx

from sia_ingestion.auth.token_manager import TokenManager
from sia_ingestion.clients.sra import SraClient
from sia_ingestion.config.models import HttpConfig
from sia_ingestion.utils.time import parse_iso_z

TOKEN_URL = "https://api.auth.dtn.com/v1/tokens/authorize"
BASE = "https://sra.dtn.com/v1"


def _client_factory():
    http_for_auth = httpx.Client()
    tm = TokenManager(
        token_url=TOKEN_URL,
        client_id="cid",
        client_secret="csec",
        audience=f"{BASE}",
        http_client=http_for_auth,
    )
    cfg = HttpConfig(timeout_seconds=5, max_retries=3, backoff_initial_seconds=0.01, backoff_max_seconds=0.05)
    return SraClient(base_url=BASE, token_manager=tm, http_cfg=cfg)


@respx.mock
def test_get_regions_returns_list():
    respx.post(TOKEN_URL).mock(return_value=httpx.Response(200, json={"access_token": "tok", "expires_in": 3600}))
    respx.get(f"{BASE}/regions").mock(return_value=httpx.Response(200, json=["CONUS", "MIDWEST"]))
    c = _client_factory()
    try:
        regions = c.get_regions()
    finally:
        c.close()
    assert regions == ["CONUS", "MIDWEST"]


@respx.mock
def test_predictions_query_assembly():
    respx.post(TOKEN_URL).mock(return_value=httpx.Response(200, json={"access_token": "tok", "expires_in": 3600}))
    captured = {}

    def _capture(req):
        captured["url"] = str(req.url)
        return httpx.Response(200, json=[])

    respx.get(f"{BASE}/predictions").mock(side_effect=_capture)

    start = parse_iso_z("2023-05-30T08:30:00Z")
    end = parse_iso_z("2023-06-01T08:00:00Z")

    c = _client_factory()
    try:
        c.predictions_raw(start=start, end=end, region_name="CONUS", prediction_type="risk-index")
    finally:
        c.close()

    url = captured["url"]
    assert "regionName=CONUS" in url
    assert "predictionType=risk-index" in url
    assert "startTime=2023-05-30T08%3A30%3A00Z" in url
    assert "endTime=2023-06-01T08%3A00%3A00Z" in url


@respx.mock
def test_predictions_requires_exactly_one_positional_param():
    c = _client_factory()
    try:
        with pytest.raises(ValueError, match="exactly one"):
            c.predictions_raw(
                start=parse_iso_z("2023-01-01T00:00:00Z"),
                end=parse_iso_z("2023-01-02T00:00:00Z"),
                region_name="CONUS",
                fips_list=["27053"],
            )
        with pytest.raises(ValueError, match="exactly one"):
            c.predictions_raw(
                start=parse_iso_z("2023-01-01T00:00:00Z"),
                end=parse_iso_z("2023-01-02T00:00:00Z"),
            )
    finally:
        c.close()


@respx.mock
def test_retry_on_500_then_success():
    respx.post(TOKEN_URL).mock(return_value=httpx.Response(200, json={"access_token": "tok", "expires_in": 3600}))
    responses = iter([
        httpx.Response(503, text="busy"),
        httpx.Response(503, text="busy"),
        httpx.Response(200, json=["X"]),
    ])
    respx.get(f"{BASE}/regions").mock(side_effect=lambda req: next(responses))
    c = _client_factory()
    try:
        out = c.regions_raw()
    finally:
        c.close()
    assert out.http_status == 200
    assert out.payload_json == ["X"]


@respx.mock
def test_no_retry_on_400():
    respx.post(TOKEN_URL).mock(return_value=httpx.Response(200, json={"access_token": "tok", "expires_in": 3600}))
    route = respx.get(f"{BASE}/regions").mock(return_value=httpx.Response(400, text="bad"))
    c = _client_factory()
    try:
        out = c.regions_raw()
    finally:
        c.close()
    assert out.http_status == 400
    assert out.error == "bad"
    assert route.call_count == 1


@respx.mock
def test_401_triggers_token_refresh_then_retry():
    """First call gets 401, TokenManager refreshes, request retries with new token."""
    auth_route = respx.post(TOKEN_URL).mock(return_value=httpx.Response(200, json={"access_token": "tok", "expires_in": 3600}))
    responses = iter([
        httpx.Response(401, text="expired"),
        httpx.Response(200, json=["OK"]),
    ])
    respx.get(f"{BASE}/regions").mock(side_effect=lambda req: next(responses))
    c = _client_factory()
    try:
        out = c.regions_raw()
    finally:
        c.close()
    assert out.http_status == 200
    # Initial fetch + one forced refresh
    assert auth_route.call_count == 2
