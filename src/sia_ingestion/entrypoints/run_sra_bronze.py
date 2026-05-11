"""Job task: SRA bronze landing."""

from __future__ import annotations

import sys

from sia_ingestion.entrypoints._common import base_arg_parser, bootstrap
from sia_ingestion.observability.logging import get_logger
from sia_ingestion.pipelines._factories import build_sra_client
from sia_ingestion.pipelines.sra_ingest import run_sra_bronze
from sia_ingestion.utils.spark import get_spark

logger = get_logger(__name__)


def main(argv: list[str] | None = None) -> int:
    parser = base_arg_parser("run_sra_bronze")
    args = parser.parse_args(argv)
    cfg, provider, run_id = bootstrap(args)
    spark = get_spark()
    client = build_sra_client(cfg, provider)
    try:
        counts = run_sra_bronze(spark=spark, cfg=cfg, client=client, run_id=run_id)
        logger.info(
            "run_sra_bronze_done",
            extra={"event": "run_sra_bronze_done", "run_id": run_id, "counts": counts},
        )
    finally:
        client.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
