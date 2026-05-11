"""DTN Storm Risk Analytics (SRA) API client.

Endpoints (v1):
  GET    /regions
  GET    /fips/region/{region}
  GET    /fips/state/{state}
  GET    /predictions
  GET    /predictions/geo-summary
  PUT    /predictions/polygon
"""

from __future__ import annotations

from datetime import datetime
from typing import Literal
from urllib.parse import quote

from sia_ingestion.auth.token_manager import TokenManager
from sia_ingestion.config.models import HttpConfig
from sia_ingestion.http.base_client import BaseClient, RawResponse
from sia_ingestion.utils.time import to_iso_z


class SraClient(BaseClient):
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
            endpoint_label_prefix="sra",
        )

    # --- raw landings (preferred for bronze) ---

    def regions_raw(self) -> RawResponse:
        return self.request_raw(endpoint="regions", method="GET", path="/regions")

    def fips_by_region_raw(self, region: str) -> RawResponse:
        return self.request_raw(
            endpoint="fips_by_region",
            method="GET",
            path=f"/fips/region/{quote(region, safe='')}",
        )

    def fips_by_state_raw(self, state: str) -> RawResponse:
        return self.request_raw(
            endpoint="fips_by_state",
            method="GET",
            path=f"/fips/state/{quote(state, safe='')}",
        )

    def predictions_raw(
        self,
        *,
        start: datetime,
        end: datetime,
        region_name: str | None = None,
        fips_list: list[str] | None = None,
        lat: float | None = None,
        lon: float | None = None,
        prediction_type: Literal["customers-out", "risk-index"] = "customers-out",
        timezone_id: str | None = None,
    ) -> RawResponse:
        query = self._predictions_query(
            start=start,
            end=end,
            region_name=region_name,
            fips_list=fips_list,
            lat=lat,
            lon=lon,
            prediction_type=prediction_type,
            timezone_id=timezone_id,
        )
        return self.request_raw(
            endpoint="predictions", method="GET", path="/predictions", query=query
        )

    def geo_summary_raw(
        self,
        *,
        start: datetime,
        end: datetime,
        region_name: str | None = None,
        fips_list: list[str] | None = None,
        lat: float | None = None,
        lon: float | None = None,
        prediction_type: Literal["customers-out", "risk-index"] = "customers-out",
        timezone_id: str | None = None,
    ) -> RawResponse:
        query = self._predictions_query(
            start=start,
            end=end,
            region_name=region_name,
            fips_list=fips_list,
            lat=lat,
            lon=lon,
            prediction_type=prediction_type,
            timezone_id=timezone_id,
        )
        return self.request_raw(
            endpoint="geo_summary",
            method="GET",
            path="/predictions/geo-summary",
            query=query,
        )

    def polygon_predictions_raw(
        self,
        *,
        geojson: dict,
        start: datetime,
        end: datetime,
        prediction_type: Literal["customers-out", "risk-index"] = "customers-out",
        timezone_id: str | None = None,
    ) -> RawResponse:
        query = {
            "startTime": to_iso_z(start),
            "endTime": to_iso_z(end),
            "predictionType": prediction_type,
            "timezoneId": timezone_id,
        }
        return self.request_raw(
            endpoint="polygon_predictions",
            method="PUT",
            path="/predictions/polygon",
            query=query,
            body=geojson,
        )

    # --- typed convenience helpers ---

    def get_regions(self) -> list[str]:
        payload = self.request_json(endpoint="regions", method="GET", path="/regions")
        return list(payload or [])

    def get_fips_by_region(self, region: str) -> list[dict]:
        payload = self.request_json(
            endpoint="fips_by_region",
            method="GET",
            path=f"/fips/region/{quote(region, safe='')}",
        )
        return list(payload or [])

    # --- internal ---

    def _predictions_query(
        self,
        *,
        start: datetime,
        end: datetime,
        region_name: str | None,
        fips_list: list[str] | None,
        lat: float | None,
        lon: float | None,
        prediction_type: str,
        timezone_id: str | None,
    ) -> dict[str, object]:
        positional = sum(
            x is not None
            for x in (
                region_name,
                fips_list if fips_list else None,
                lat if lat is not None and lon is not None else None,
            )
        )
        if positional != 1:
            raise ValueError(
                "exactly one of region_name, fips_list, or (lat & lon) must be provided"
            )
        query: dict[str, object] = {
            "startTime": to_iso_z(start),
            "endTime": to_iso_z(end),
            "predictionType": prediction_type,
        }
        if region_name is not None:
            query["regionName"] = region_name
        if fips_list:
            query["fipsList"] = ",".join(fips_list)
        if lat is not None and lon is not None:
            query["lat"] = lat
            query["lon"] = lon
        if timezone_id:
            query["timezoneId"] = timezone_id
        return query
