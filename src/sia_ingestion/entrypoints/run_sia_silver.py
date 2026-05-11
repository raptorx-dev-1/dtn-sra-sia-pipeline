"""Job task: SIA silver transforms (lifecycle + per-event tables) + SIA gold refresh."""

from __future__ import annotations

import sys

from sia_ingestion.entrypoints._common import base_arg_parser, bootstrap
from sia_ingestion.gold import active_storm_events
from sia_ingestion.observability.logging import get_logger
from sia_ingestion.silver import (
    sia_event_geojson,
    sia_event_predictions,
    sia_hourly_predictions,
    sia_service_area,
    sia_similar_storms,
    sia_weather_events,
)
from sia_ingestion.utils.spark import get_spark

logger = get_logger(__name__)


def main(argv: list[str] | None = None) -> int:
    parser = base_arg_parser("run_sia_silver")
    args = parser.parse_args(argv)
    cfg, _provider, run_id = bootstrap(args)
    spark = get_spark()
    uc = cfg.unity_catalog
    lifecycle_cfg = cfg.source.lifecycle
    if lifecycle_cfg is None:
        raise RuntimeError("source.lifecycle must be set for SIA silver")

    # Lifecycle MERGE — load-bearing; runs first.
    metrics = sia_weather_events.upsert_lifecycle(
        spark, uc,
        run_id=run_id,
        close_after_missed_polls=lifecycle_cfg.close_after_missed_polls,
    )

    evt_pred_rows = sia_event_predictions.upsert(spark, uc, run_id=run_id)
    similar_rows = sia_similar_storms.upsert(spark, uc, run_id=run_id)
    geo_rows = sia_event_geojson.upsert(spark, uc, run_id=run_id)
    hourly_rows = sia_hourly_predictions.upsert(spark, uc, run_id=run_id)
    sa_rows = sia_service_area.upsert(spark, uc, run_id=run_id)

    gold_rows = active_storm_events.rebuild(spark, uc)

    logger.info(
        "run_sia_silver_done",
        extra={
            "event": "run_sia_silver_done",
            "run_id": run_id,
            "lifecycle": metrics,
            "event_predictions_for_run": evt_pred_rows,
            "similar_storms_for_run": similar_rows,
            "event_geojson_for_run": geo_rows,
            "hourly_predictions_for_run": hourly_rows,
            "service_area_total": sa_rows,
            "active_storm_events_total": gold_rows,
        },
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
