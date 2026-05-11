"""Job task: SIA bronze landing (poll + per-event fan-out)."""

from __future__ import annotations

import sys

from sia_ingestion.entrypoints._common import base_arg_parser, bootstrap
from sia_ingestion.observability.logging import get_logger
from sia_ingestion.pipelines._factories import build_sia_client
from sia_ingestion.pipelines.sia_ingest import run_sia_bronze
from sia_ingestion.utils.spark import get_spark

logger = get_logger(__name__)


def main(argv: list[str] | None = None) -> int:
    parser = base_arg_parser("run_sia_bronze")
    args = parser.parse_args(argv)
    cfg, provider, run_id = bootstrap(args)
    spark = get_spark()
    client = build_sia_client(cfg, provider)
    try:
        counts = run_sia_bronze(spark=spark, cfg=cfg, client=client, run_id=run_id)
        logger.info(
            "run_sia_bronze_done",
            extra={"event": "run_sia_bronze_done", "run_id": run_id, "counts": counts},
        )
    finally:
        client.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
