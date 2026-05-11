"""OAuth 2.0 client_credentials TokenManager for DTN APIs.

The auth server is shared by SRA and SIA but the `audience` claim differs, so
each API gets its own TokenManager instance.

Defensive design notes:
- The Postman example shows a 90-second TTL. Real TTLs are unknown. We refresh
  at `exp - refresh_skew_seconds` and clamp the cache window to 60s when
  `expires_in <= 120` so we never sit on a token that's about to die.
- `bearer()` is thread-safe so the per-event SIA fan-out (ThreadPoolExecutor)
  doesn't trigger concurrent refresh storms.
- On 401, callers can call `force_refresh()` and retry once before bubbling.
"""

from __future__ import annotations

import base64
import json
import threading
import time
from dataclasses import dataclass

import httpx

from sia_ingestion.observability.logging import get_logger

logger = get_logger(__name__)

_REFRESH_CLAMP_THRESHOLD_S = 120
_CLAMPED_WINDOW_S = 60


@dataclass
class _CachedToken:
    token: str
    expires_at_monotonic: float


class TokenManager:
    def __init__(
        self,
        token_url: str,
        client_id: str,
        client_secret: str,
        audience: str,
        http_client: httpx.Client,
        refresh_skew_seconds: int = 15,
    ) -> None:
        self._token_url = token_url
        self._client_id = client_id
        self._client_secret = client_secret
        self._audience = audience
        self._http = http_client
        self._skew = refresh_skew_seconds
        self._lock = threading.Lock()
        self._cached: _CachedToken | None = None

    def bearer(self) -> str:
        """Return a valid bearer token, refreshing if needed."""
        with self._lock:
            if self._cached is None or time.monotonic() >= self._cached.expires_at_monotonic:
                self._cached = self._fetch()
            return self._cached.token

    def force_refresh(self) -> str:
        """Discard any cached token and fetch a new one (call after a 401)."""
        with self._lock:
            self._cached = self._fetch()
            return self._cached.token

    def _fetch(self) -> _CachedToken:
        body = {
            "grant_type": "client_credentials",
            "client_id": self._client_id,
            "client_secret": self._client_secret,
            "audience": self._audience,
        }
        response = self._http.post(self._token_url, json=body)
        response.raise_for_status()
        payload = response.json()
        token = payload.get("access_token")
        if not token:
            raise RuntimeError(
                f"auth server response missing access_token (audience={self._audience})"
            )
        expires_in_raw = payload.get("expires_in", 60)
        try:
            expires_in = int(expires_in_raw)
        except (TypeError, ValueError):
            expires_in = 60

        # Defensive clamp for very-short-TTL servers (90s example)
        if expires_in <= _REFRESH_CLAMP_THRESHOLD_S:
            window = min(expires_in, _CLAMPED_WINDOW_S)
        else:
            window = max(expires_in - self._skew, 1)

        expires_at = time.monotonic() + window

        # Best-effort: log a few claims so we can observe quotas in prod
        claims = _safe_decode_jwt_claims(token)
        logger.info(
            "auth_token_refresh",
            extra={
                "event": "auth_token_refresh",
                "audience": self._audience,
                "expires_in_advertised_s": expires_in,
                "cache_window_s": window,
                "rps": claims.get("rps"),
                "quota": claims.get("quota"),
                "tier": claims.get("tier"),
                "customer_id": claims.get("customerId"),
            },
        )
        return _CachedToken(token=token, expires_at_monotonic=expires_at)


def _safe_decode_jwt_claims(token: str) -> dict[str, object]:
    """Best-effort JWT payload decode. Never raises — returns {} on any error."""
    try:
        parts = token.split(".")
        if len(parts) != 3:
            return {}
        padded = parts[1] + "=" * (-len(parts[1]) % 4)
        decoded = base64.urlsafe_b64decode(padded.encode("ascii"))
        claims = json.loads(decoded)
        return claims if isinstance(claims, dict) else {}
    except Exception:
        return {}
