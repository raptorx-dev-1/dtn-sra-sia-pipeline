"""SRA bronze landing pipeline.

For each scheduled run:
  1. Discover regions via /regions (or use explicit list).
  2. Land /regions response.
  3. For each region, land /fips/region/{region}.
  4. For each (region, prediction_type), land /predictions and (optionally)
     /predictions/geo-summary for the configured forecast window.
  5. (Optional) PUT /predictions/polygon — disabled by default.

All landings go through BronzeWriter, which is idempotent on
(run_id, endpoint, request_hash).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from sia_ingestion.bronze.writer import BronzeWriter, RunMetricsWriter
from sia_ingestion.clients.sra import SraClient
from sia_ingestion.config.models import AppConfig, SraIngestConfig
from sia_ingestion.http.base_client import RawResponse
from sia_ingestion.observability.logging import get_logger
from sia_ingestion.utils.time import forecast_window, utc_now

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

logger = get_logger(__name__)


def run_sra_bronze(
    *,
    spark: SparkSession,
    cfg: AppConfig,
    client: SraClient,
    run_id: str,
    task_id: str | None = None,
) -> dict[str, int]:
    if cfg.source.source != "sra":
        raise ValueError("run_sra_bronze requires source=sra config")
    ingest = cfg.source.ingest
    if not isinstance(ingest, SraIngestConfig):
        raise TypeError("expected SraIngestConfig under source.ingest")

    writer = BronzeWriter(spark=spark, uc=cfg.unity_catalog, source="sra", run_id=run_id, task_id=task_id)
    writer.ensure_table()
    metrics = RunMetricsWriter(spark=spark, uc=cfg.unity_catalog)
    metrics.ensure_table()

    counts: dict[str, int] = {}

    # 1. /regions
    regions: list[str] = []
    if "regions" in ingest.pull_endpoints or ingest.region_strategy == "discover":
        started = utc_now()
        raw = client.regions_raw()
        inserted = writer.write([raw])
        counts["regions"] = counts.get("regions", 0) + inserted
        if raw.payload_json and isinstance(raw.payload_json, list):
            regions = [str(x) for x in raw.payload_json]
        metrics.append(
            run_id=run_id, source="sra", endpoint="regions",
            started_at=started, finished_at=utc_now(),
            rows_landed=inserted,
            status="success" if raw.error is None else "failure",
            error_message=raw.error,
        )

    if ingest.region_strategy == "explicit" and ingest.explicit_regions:
        regions = list(ingest.explicit_regions)

    if not regions:
        logger.warning(
            "sra_no_regions_resolved",
            extra={"event": "sra_no_regions_resolved", "run_id": run_id},
        )
        return counts

    # 2. /fips/region/{region}
    if "fips_by_region" in ingest.pull_endpoints:
        started = utc_now()
        raws: list[RawResponse] = []
        errors = 0
        for region in regions:
            r = client.fips_by_region_raw(region)
            raws.append(r)
            if r.error:
                errors += 1
        inserted = writer.write(raws)
        counts["fips_by_region"] = counts.get("fips_by_region", 0) + inserted
        metrics.append(
            run_id=run_id, source="sra", endpoint="fips_by_region",
            started_at=started, finished_at=utc_now(),
            rows_landed=inserted,
            status="failure" if errors and errors == len(regions) else ("partial" if errors else "success"),
            error_count=errors,
        )

    # 3. /predictions and /predictions/geo-summary per (region, prediction_type)
    start, end = forecast_window(ingest.forecast_horizon_days)
    if "predictions" in ingest.pull_endpoints:
        started = utc_now()
        raws_p: list[RawResponse] = []
        errors_p = 0
        for region in regions:
            for ptype in ingest.prediction_types:
                r = client.predictions_raw(
                    start=start, end=end, region_name=region, prediction_type=ptype
                )
                raws_p.append(r)
                if r.error:
                    errors_p += 1
        inserted = writer.write(raws_p)
        counts["predictions"] = counts.get("predictions", 0) + inserted
        metrics.append(
            run_id=run_id, source="sra", endpoint="predictions",
            started_at=started, finished_at=utc_now(),
            rows_landed=inserted,
            status="failure" if errors_p and errors_p == len(raws_p) else ("partial" if errors_p else "success"),
            error_count=errors_p,
        )

    if "geo_summary" in ingest.pull_endpoints:
        started = utc_now()
        raws_g: list[RawResponse] = []
        errors_g = 0
        for region in regions:
            for ptype in ingest.prediction_types:
                r = client.geo_summary_raw(
                    start=start, end=end, region_name=region, prediction_type=ptype
                )
                raws_g.append(r)
                if r.error:
                    errors_g += 1
        inserted = writer.write(raws_g)
        counts["geo_summary"] = counts.get("geo_summary", 0) + inserted
        metrics.append(
            run_id=run_id, source="sra", endpoint="geo_summary",
            started_at=started, finished_at=utc_now(),
            rows_landed=inserted,
            status="failure" if errors_g and errors_g == len(raws_g) else ("partial" if errors_g else "success"),
            error_count=errors_g,
        )

    # 4. polygon — disabled by default
    if ingest.polygon.enabled:
        logger.info(
            "sra_polygon_enabled_but_no_source_configured",
            extra={"event": "sra_polygon_skipped", "run_id": run_id},
        )

    logger.info(
        "sra_bronze_complete",
        extra={"event": "sra_bronze_complete", "run_id": run_id, "counts": counts},
    )
    return counts
