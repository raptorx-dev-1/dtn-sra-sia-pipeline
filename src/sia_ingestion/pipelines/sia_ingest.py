"""SIA bronze landing pipeline.

For each scheduled (hourly) run:
  1. Land /health-check.
  2. Land /weather-events for the configured window. Parse out event ids.
  3. Land /hourly-predictions and /service-area-geojson (per configured geo levels).
  4. Fan out per event (ThreadPoolExecutor) to land /event-predictions,
     /similar-storms, /event-geojson at the configured geo levels.

Token refresh is centralized in TokenManager (thread-safe) so the fan-out
shares one bearer cache.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import timedelta
from typing import TYPE_CHECKING

from sia_ingestion.bronze.writer import BronzeWriter, RunMetricsWriter
from sia_ingestion.clients.sia import SiaClient
from sia_ingestion.config.models import AppConfig, SiaIngestConfig
from sia_ingestion.http.base_client import RawResponse
from sia_ingestion.observability.logging import get_logger
from sia_ingestion.utils.time import utc_now

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

logger = get_logger(__name__)


def _extract_event_ids(payload: object) -> list[str]:
    """Best-effort: pull weather_event_id values from /weather-events response.

    Postman gives no schema, so we accept either a list of dicts or a dict
    containing a list. We probe a few common id field names.
    """
    items: list[dict] = []
    if isinstance(payload, list):
        items = [x for x in payload if isinstance(x, dict)]
    elif isinstance(payload, dict):
        for key in ("events", "weatherEvents", "data", "items"):
            v = payload.get(key)
            if isinstance(v, list):
                items = [x for x in v if isinstance(x, dict)]
                break
    ids: list[str] = []
    for item in items:
        for key in (
            "weatherEventId",
            "weather_event_id",
            "id",
            "eventId",
            "event_id",
        ):
            if key in item and item[key] is not None:
                ids.append(str(item[key]))
                break
    # Deduplicate while preserving order
    seen: set[str] = set()
    out: list[str] = []
    for i in ids:
        if i not in seen:
            seen.add(i)
            out.append(i)
    return out


def run_sia_bronze(
    *,
    spark: SparkSession,
    cfg: AppConfig,
    client: SiaClient,
    run_id: str,
    task_id: str | None = None,
) -> dict[str, int]:
    if cfg.source.source != "sia":
        raise ValueError("run_sia_bronze requires source=sia config")
    ingest = cfg.source.ingest
    if not isinstance(ingest, SiaIngestConfig):
        raise TypeError("expected SiaIngestConfig under source.ingest")

    writer = BronzeWriter(spark=spark, uc=cfg.unity_catalog, source="sia", run_id=run_id, task_id=task_id)
    writer.ensure_table()
    metrics = RunMetricsWriter(spark=spark, uc=cfg.unity_catalog)
    metrics.ensure_table()

    counts: dict[str, int] = {}

    # 1. /health-check
    if "health_check" in ingest.poll_endpoints:
        started = utc_now()
        r = client.health_check_raw()
        inserted = writer.write([r])
        counts["health_check"] = counts.get("health_check", 0) + inserted
        metrics.append(
            run_id=run_id, source="sia", endpoint="health_check",
            started_at=started, finished_at=utc_now(),
            rows_landed=inserted,
            status="success" if r.error is None else "failure",
            error_message=r.error,
        )

    # 2. /weather-events
    event_ids: list[str] = []
    if "weather_events" in ingest.poll_endpoints:
        started = utc_now()
        end = utc_now()
        start = end - timedelta(hours=ingest.weather_events_window_hours)
        r = client.weather_events_raw(start=start, end=end)
        inserted = writer.write([r])
        counts["weather_events"] = counts.get("weather_events", 0) + inserted
        if r.error is None:
            event_ids = _extract_event_ids(r.payload_json)
        metrics.append(
            run_id=run_id, source="sia", endpoint="weather_events",
            started_at=started, finished_at=utc_now(),
            rows_landed=inserted,
            status="success" if r.error is None else "failure",
            error_message=r.error,
        )

    # 3. /hourly-predictions
    if "hourly_predictions" in ingest.poll_endpoints:
        started = utc_now()
        ptype = ingest.prediction_types[0] if ingest.prediction_types else "outages"
        r = client.hourly_predictions_raw(prediction_type=ptype)
        inserted = writer.write([r])
        counts["hourly_predictions"] = counts.get("hourly_predictions", 0) + inserted
        metrics.append(
            run_id=run_id, source="sia", endpoint="hourly_predictions",
            started_at=started, finished_at=utc_now(),
            rows_landed=inserted,
            status="success" if r.error is None else "failure",
            error_message=r.error,
        )

    # 3b. /service-area-geojson per geo_level
    if "service_area_geojson" in ingest.poll_endpoints:
        started = utc_now()
        raws: list[RawResponse] = []
        errs = 0
        for level in ingest.geo_levels.service_area_geojson:
            r = client.service_area_geojson_raw(geolevel=level)
            raws.append(r)
            if r.error:
                errs += 1
        inserted = writer.write(raws)
        counts["service_area_geojson"] = counts.get("service_area_geojson", 0) + inserted
        metrics.append(
            run_id=run_id, source="sia", endpoint="service_area_geojson",
            started_at=started, finished_at=utc_now(),
            rows_landed=inserted,
            status="failure" if errs and errs == len(raws) else ("partial" if errs else "success"),
            error_count=errs,
        )

    # 4. per-event fan-out
    if event_ids and ingest.per_event_endpoints:
        per_event_counts = _fanout_per_event(
            client=client,
            writer=writer,
            metrics=metrics,
            run_id=run_id,
            event_ids=event_ids,
            ingest=ingest,
        )
        for k, v in per_event_counts.items():
            counts[k] = counts.get(k, 0) + v

    logger.info(
        "sia_bronze_complete",
        extra={
            "event": "sia_bronze_complete",
            "run_id": run_id,
            "counts": counts,
            "event_count": len(event_ids),
        },
    )
    return counts


def _fanout_per_event(
    *,
    client: SiaClient,
    writer: BronzeWriter,
    metrics: RunMetricsWriter,
    run_id: str,
    event_ids: list[str],
    ingest: SiaIngestConfig,
) -> dict[str, int]:
    counts: dict[str, int] = {}
    started = utc_now()
    bucket: dict[str, list[RawResponse]] = {ep: [] for ep in ingest.per_event_endpoints}
    errs: dict[str, int] = {ep: 0 for ep in ingest.per_event_endpoints}

    def _calls_for_event(eid: str) -> list[tuple[str, RawResponse]]:
        out: list[tuple[str, RawResponse]] = []
        if "event_predictions" in ingest.per_event_endpoints:
            for level in ingest.geo_levels.event_predictions:
                ptype = ingest.prediction_types[0] if ingest.prediction_types else "outages"
                out.append(
                    ("event_predictions", client.event_predictions_raw(eid, geolevel=level, prediction_type=ptype))
                )
        if "similar_storms" in ingest.per_event_endpoints:
            out.append(("similar_storms", client.similar_storms_raw(eid)))
        if "event_geojson" in ingest.per_event_endpoints:
            for level in ingest.geo_levels.event_geojson:
                out.append(("event_geojson", client.event_geojson_raw(eid, geo_level=level)))
        return out

    with ThreadPoolExecutor(max_workers=ingest.fanout_max_workers) as pool:
        futures = {pool.submit(_calls_for_event, eid): eid for eid in event_ids}
        for fut in as_completed(futures):
            eid = futures[fut]
            try:
                results = fut.result()
            except Exception as e:
                logger.warning(
                    "sia_event_fanout_failed",
                    extra={
                        "event": "sia_event_fanout_failed",
                        "weather_event_id": eid,
                        "error": str(e),
                    },
                )
                continue
            for endpoint, raw in results:
                bucket[endpoint].append(raw)
                if raw.error:
                    errs[endpoint] += 1

    for endpoint, raws in bucket.items():
        if not raws:
            continue
        inserted = writer.write(raws)
        counts[endpoint] = counts.get(endpoint, 0) + inserted
        metrics.append(
            run_id=run_id, source="sia", endpoint=endpoint,
            started_at=started, finished_at=utc_now(),
            rows_landed=inserted,
            status="failure" if errs[endpoint] and errs[endpoint] == len(raws) else ("partial" if errs[endpoint] else "success"),
            error_count=errs[endpoint],
        )

    return counts
