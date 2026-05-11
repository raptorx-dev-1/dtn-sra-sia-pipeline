"""Job task: SRA gold roll-ups."""

from __future__ import annotations

import sys

from sia_ingestion.entrypoints._common import base_arg_parser, bootstrap
from sia_ingestion.gold import region_risk_summary
from sia_ingestion.observability.logging import get_logger
from sia_ingestion.utils.spark import get_spark

logger = get_logger(__name__)


def main(argv: list[str] | None = None) -> int:
    parser = base_arg_parser("run_sra_gold")
    args = parser.parse_args(argv)
    cfg, _provider, run_id = bootstrap(args)
    spark = get_spark()
    rrs_rows = region_risk_summary.rebuild(spark, cfg.unity_catalog)
    logger.info(
        "run_sra_gold_done",
        extra={"event": "run_sra_gold_done", "run_id": run_id, "rrs_rows": rrs_rows},
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
