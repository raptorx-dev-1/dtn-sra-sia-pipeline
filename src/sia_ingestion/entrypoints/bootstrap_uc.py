"""Idempotent CREATE SCHEMA / CREATE TABLE IF NOT EXISTS for the medallion.

Runs as the first task of each job. Cheap when everything already exists.
"""

from __future__ import annotations

import sys

from sia_ingestion.bronze.writer import BronzeWriter, RunMetricsWriter
from sia_ingestion.entrypoints._common import base_arg_parser, bootstrap
from sia_ingestion.gold import active_storm_events as gold_active_events
from sia_ingestion.gold import region_risk_summary as gold_rrs
from sia_ingestion.observability.logging import get_logger
from sia_ingestion.silver import (
    sia_event_geojson,
    sia_event_predictions,
    sia_hourly_predictions,
    sia_service_area,
    sia_similar_storms,
    sia_weather_events,
    sra_dims,
    sra_geo_summary,
    sra_predictions,
)
from sia_ingestion.utils.spark import get_spark

logger = get_logger(__name__)


def main(argv: list[str] | None = None) -> int:
    parser = base_arg_parser("bootstrap_uc")
    args = parser.parse_args(argv)
    cfg, _provider, _run_id = bootstrap(args)
    spark = get_spark()
    uc = cfg.unity_catalog

    for layer in ("bronze", "silver", "gold"):
        schema_name = getattr(uc.schemas, layer)
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {uc.catalog}.{schema_name}")

    # Bronze
    for source in ("sra", "sia"):
        BronzeWriter(spark=spark, uc=uc, source=source, run_id="bootstrap").ensure_table()  # type: ignore[arg-type]
    RunMetricsWriter(spark=spark, uc=uc).ensure_table()

    # Silver
    sra_dims.ensure_regions_dim(spark, uc)
    sra_dims.ensure_fips_dim(spark, uc)
    sra_predictions.ensure_table(spark, uc)
    sra_geo_summary.ensure_table(spark, uc)
    sia_weather_events.ensure_table(spark, uc)
    sia_event_predictions.ensure_table(spark, uc)
    sia_similar_storms.ensure_table(spark, uc)
    sia_event_geojson.ensure_table(spark, uc)
    sia_hourly_predictions.ensure_table(spark, uc)
    sia_service_area.ensure_table(spark, uc)

    # Gold
    gold_rrs.ensure_table(spark, uc)
    gold_active_events.ensure_table(spark, uc)

    logger.info("bootstrap_uc_complete", extra={"event": "bootstrap_uc_complete", "catalog": uc.catalog})
    return 0


if __name__ == "__main__":
    sys.exit(main())
