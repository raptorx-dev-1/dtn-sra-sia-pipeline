"""Pydantic v2 models for the merged YAML configuration tree."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, HttpUrl, model_validator


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=False)


class MedallionSchemas(_Strict):
    bronze: str = "bronze"
    silver: str = "silver"
    gold: str = "gold"


class UnityCatalog(_Strict):
    catalog: str
    schemas: MedallionSchemas = Field(default_factory=MedallionSchemas)

    def fq(self, schema_layer: Literal["bronze", "silver", "gold"], table: str) -> str:
        schema = getattr(self.schemas, schema_layer)
        return f"{self.catalog}.{schema}.{table}"


class DbSecretsConfig(_Strict):
    scope: str


class SecretsConfig(_Strict):
    provider: Literal["task_params", "databricks"] = "task_params"
    databricks: DbSecretsConfig | None = None

    @model_validator(mode="after")
    def _check_databricks(self) -> SecretsConfig:
        if self.provider == "databricks" and self.databricks is None:
            raise ValueError(
                "secrets.provider='databricks' requires secrets.databricks.scope to be set"
            )
        return self


class ObservabilityConfig(_Strict):
    log_level: str = "INFO"
    emit_run_metrics_table: str = "silver.ingestion_runs"


class HttpConfig(_Strict):
    timeout_seconds: int = 60
    max_retries: int = 5
    backoff_initial_seconds: float = 1.0
    backoff_max_seconds: float = 30.0


class AuthConfig(_Strict):
    token_url: HttpUrl
    refresh_skew_seconds: int = 15


class ScheduleConfig(_Strict):
    cron: str
    timezone: str = "UTC"


class SecretKeyMap(_Strict):
    client_id: str
    client_secret: str


class PolygonConfig(_Strict):
    enabled: bool = False


class SraIngestConfig(_Strict):
    forecast_horizon_days: int = 7
    prediction_types: list[Literal["customers-out", "risk-index"]] = Field(
        default_factory=lambda: ["customers-out", "risk-index"]
    )
    region_strategy: Literal["discover", "explicit"] = "discover"
    explicit_regions: list[str] = Field(default_factory=list)
    pull_endpoints: list[Literal["regions", "fips_by_region", "predictions", "geo_summary"]] = (
        Field(
            default_factory=lambda: [
                "regions",
                "fips_by_region",
                "predictions",
                "geo_summary",
            ]
        )
    )
    polygon: PolygonConfig = Field(default_factory=PolygonConfig)


class SiaGeoLevels(_Strict):
    event_geojson: list[str] = Field(default_factory=lambda: ["State"])
    event_predictions: list[str] = Field(default_factory=lambda: ["State"])
    service_area_geojson: list[str] = Field(default_factory=lambda: ["State"])


class SiaIngestConfig(_Strict):
    poll_endpoints: list[
        Literal["health_check", "weather_events", "hourly_predictions", "service_area_geojson"]
    ] = Field(
        default_factory=lambda: [
            "health_check",
            "weather_events",
            "hourly_predictions",
            "service_area_geojson",
        ]
    )
    per_event_endpoints: list[
        Literal["event_predictions", "similar_storms", "event_geojson"]
    ] = Field(
        default_factory=lambda: ["event_predictions", "similar_storms", "event_geojson"]
    )
    geo_levels: SiaGeoLevels = Field(default_factory=SiaGeoLevels)
    prediction_types: list[str] = Field(default_factory=lambda: ["outages"])
    weather_events_window_hours: int = 24
    fanout_max_workers: int = 8


class SiaLifecycleConfig(_Strict):
    close_after_missed_polls: int = 3
    closed_event_relookup_days: int = 0


class SourceConfig(_Strict):
    """Per-source config. Discriminated by `source` at the loader level."""

    source: Literal["sra", "sia"]
    base_url: HttpUrl
    audience: HttpUrl
    secret_keys: SecretKeyMap
    schedule: ScheduleConfig
    ingest: SraIngestConfig | SiaIngestConfig
    lifecycle: SiaLifecycleConfig | None = None

    @model_validator(mode="after")
    def _validate_source_specific(self) -> SourceConfig:
        if self.source == "sra" and not isinstance(self.ingest, SraIngestConfig):
            raise ValueError("source=sra requires SraIngestConfig under `ingest`")
        if self.source == "sia":
            if not isinstance(self.ingest, SiaIngestConfig):
                raise ValueError("source=sia requires SiaIngestConfig under `ingest`")
            if self.lifecycle is None:
                # Sensible default if operator omits lifecycle for SIA
                object.__setattr__(self, "lifecycle", SiaLifecycleConfig())
        return self


class AppConfig(_Strict):
    """Root merged config object passed into pipelines."""

    unity_catalog: UnityCatalog
    secrets: SecretsConfig = Field(default_factory=SecretsConfig)
    observability: ObservabilityConfig = Field(default_factory=ObservabilityConfig)
    http: HttpConfig = Field(default_factory=HttpConfig)
    auth: AuthConfig
    source: SourceConfig


# Re-exported for convenience
SourceLiteral = Annotated[Literal["sra", "sia"], "source kind"]
