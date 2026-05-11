from __future__ import annotations

import httpx
import respx

from sia_ingestion.auth.token_manager import TokenManager
from sia_ingestion.clients.sia import SiaClient
from sia_ingestion.config.models import HttpConfig

TOKEN_URL = "https://api.auth.dtn.com/v1/tokens/authorize"
BASE = "https://sia.dtn.com/v1"


def _client_factory() -> SiaClient:
    http_for_auth = httpx.Client()
    tm = TokenManager(
        token_url=TOKEN_URL,
        client_id="cid",
        client_secret="csec",
        audience="https://sia.dtn.com",
        http_client=http_for_auth,
    )
    cfg = HttpConfig(timeout_seconds=5, max_retries=3, backoff_initial_seconds=0.01, backoff_max_seconds=0.05)
    return SiaClient(base_url=BASE, token_manager=tm, http_cfg=cfg)


@respx.mock
def test_event_predictions_path_and_params():
    respx.post(TOKEN_URL).mock(return_value=httpx.Response(200, json={"access_token": "tok", "expires_in": 3600}))
    captured = {}

    def cap(req):
        captured["url"] = str(req.url)
        return httpx.Response(200, json={"ok": True})

    route = respx.get(url__regex=rf"{BASE}/event-predictions/.*").mock(side_effect=cap)
    c = _client_factory()
    try:
        out = c.event_predictions_raw("evt-123/with slash", geolevel="State", prediction_type="outages")
    finally:
        c.close()
    assert route.called
    assert "/event-predictions/evt-123%2Fwith%20slash" in captured["url"]
    assert "geolevel=State" in captured["url"]
    assert "predictionType=outages" in captured["url"]
    assert out.payload_json == {"ok": True}


@respx.mock
def test_get_weather_events_handles_list_and_envelope_responses():
    respx.post(TOKEN_URL).mock(return_value=httpx.Response(200, json={"access_token": "tok", "expires_in": 3600}))
    # First test: list at top level
    respx.get(f"{BASE}/weather-events").mock(
        return_value=httpx.Response(200, json=[{"id": "e1"}, {"id": "e2"}])
    )
    c = _client_factory()
    try:
        events = c.get_weather_events()
    finally:
        c.close()
    assert events == [{"id": "e1"}, {"id": "e2"}]


@respx.mock
def test_get_weather_events_unwraps_events_envelope():
    respx.post(TOKEN_URL).mock(return_value=httpx.Response(200, json={"access_token": "tok", "expires_in": 3600}))
    respx.get(f"{BASE}/weather-events").mock(
        return_value=httpx.Response(200, json={"events": [{"id": "e3"}]})
    )
    c = _client_factory()
    try:
        events = c.get_weather_events()
    finally:
        c.close()
    assert events == [{"id": "e3"}]


@respx.mock
def test_health_check_raw_landing():
    respx.post(TOKEN_URL).mock(return_value=httpx.Response(200, json={"access_token": "tok", "expires_in": 3600}))
    respx.get(f"{BASE}/health-check").mock(return_value=httpx.Response(200, json={"status": "ok"}))
    c = _client_factory()
    try:
        out = c.health_check_raw()
    finally:
        c.close()
    assert out.endpoint == "health_check"
    assert out.http_status == 200
    assert out.payload_json == {"status": "ok"}
