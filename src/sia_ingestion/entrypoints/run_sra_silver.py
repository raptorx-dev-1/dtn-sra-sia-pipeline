"""Job task: SRA silver transforms."""

from __future__ import annotations

import sys

from sia_ingestion.entrypoints._common import base_arg_parser, bootstrap
from sia_ingestion.observability.logging import get_logger
from sia_ingestion.silver import sra_dims, sra_geo_summary, sra_predictions
from sia_ingestion.utils.spark import get_spark

logger = get_logger(__name__)


def main(argv: list[str] | None = None) -> int:
    parser = base_arg_parser("run_sra_silver")
    args = parser.parse_args(argv)
    cfg, _provider, run_id = bootstrap(args)
    spark = get_spark()
    uc = cfg.unity_catalog

    regions_rows = sra_dims.upsert_regions_dim(spark, uc, run_id=run_id)
    fips_rows = sra_dims.upsert_fips_dim(spark, uc, run_id=run_id)
    pred_rows = sra_predictions.upsert(spark, uc, run_id=run_id)
    geo_rows = sra_geo_summary.upsert(spark, uc, run_id=run_id)

    logger.info(
        "run_sra_silver_done",
        extra={
            "event": "run_sra_silver_done",
            "run_id": run_id,
            "regions_total": regions_rows,
            "fips_total": fips_rows,
            "predictions_for_run": pred_rows,
            "geo_summary_for_run": geo_rows,
        },
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
