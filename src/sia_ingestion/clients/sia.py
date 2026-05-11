"""DTN Storm Impact Analytics (SIA) API client.

Endpoints (v1):
  GET    /health-check
  GET    /weather-events
  GET    /hourly-predictions
  GET    /service-area-geojson
  GET    /event-predictions/{WEATHER_EVENT_ID}
  GET    /similar-storms/{WEATHER_EVENT_ID}
  GET    /event-geojson/{WEATHER_EVENT_ID}
"""

from __future__ import annotations

from datetime import datetime
from urllib.parse import quote

from sia_ingestion.auth.token_manager import TokenManager
from sia_ingestion.config.models import HttpConfig
from sia_ingestion.http.base_client import BaseClient, RawResponse
from sia_ingestion.utils.time import to_iso_z


class SiaClient(BaseClient):
    def __init__(
        self,
        *,
        base_url: str,
        token_manager: TokenManager,
        http_cfg: HttpConfig,
    ) -> None:
        super().__init__(
            base_url=base_url,
            token_manager=token_manager,
            http_cfg=http_cfg,
            endpoint_label_prefix="sia",
        )

    # --- raw landings ---

    def health_check_raw(self) -> RawResponse:
        return self.request_raw(endpoint="health_check", method="GET", path="/health-check")

    def weather_events_raw(
        self,
        *,
        start: datetime | None = None,
        end: datetime | None = None,
        prediction_type: str = "outages",
    ) -> RawResponse:
        query: dict[str, object] = {"predictionType": prediction_type}
        if start is not None:
            query["startTime"] = to_iso_z(start)
        if end is not None:
            query["endTime"] = to_iso_z(end)
        return self.request_raw(
            endpoint="weather_events",
            method="GET",
            path="/weather-events",
            query=query,
        )

    def hourly_predictions_raw(self, *, prediction_type: str = "outages") -> RawResponse:
        return self.request_raw(
            endpoint="hourly_predictions",
            method="GET",
            path="/hourly-predictions",
            query={"predictionType": prediction_type},
        )

    def service_area_geojson_raw(self, *, geolevel: str = "State") -> RawResponse:
        return self.request_raw(
            endpoint="service_area_geojson",
            method="GET",
            path="/service-area-geojson",
            query={"geolevel": geolevel},
        )

    def event_predictions_raw(
        self,
        weather_event_id: str,
        *,
        geolevel: str = "State",
        prediction_type: str = "outages",
    ) -> RawResponse:
        return self.request_raw(
            endpoint="event_predictions",
            method="GET",
            path=f"/event-predictions/{quote(weather_event_id, safe='')}",
            query={"geolevel": geolevel, "predictionType": prediction_type},
        )

    def similar_storms_raw(
        self,
        weather_event_id: str,
        *,
        territory_id: str | None = None,
    ) -> RawResponse:
        return self.request_raw(
            endpoint="similar_storms",
            method="GET",
            path=f"/similar-storms/{quote(weather_event_id, safe='')}",
            query={"territoryId": territory_id},
        )

    def event_geojson_raw(
        self,
        weather_event_id: str,
        *,
        geo_level: str = "State",
    ) -> RawResponse:
        return self.request_raw(
            endpoint="event_geojson",
            method="GET",
            path=f"/event-geojson/{quote(weather_event_id, safe='')}",
            query={"geoLevel": geo_level},
        )

    # --- typed helpers ---

    def get_weather_events(
        self,
        *,
        start: datetime | None = None,
        end: datetime | None = None,
        prediction_type: str = "outages",
    ) -> list[dict]:
        raw = self.weather_events_raw(start=start, end=end, prediction_type=prediction_type)
        if raw.error:
            raise RuntimeError(f"weather_events failed: {raw.http_status} {raw.error[:300]}")
        payload = raw.payload_json
        if isinstance(payload, list):
            return payload
        if isinstance(payload, dict):
            for key in ("events", "weatherEvents", "data"):
                if key in payload and isinstance(payload[key], list):
                    return payload[key]
        return []
