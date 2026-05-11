"""Bronze writer: idempotent append into Delta tables.

Uses MERGE keyed on (run_id, endpoint, request_hash) so re-running a job task
within the same run_id is a no-op. This is the safety net for retries.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Literal

from sia_ingestion.bronze.schema import BRONZE_RAW_SCHEMA, INGESTION_RUNS_SCHEMA
from sia_ingestion.config.models import UnityCatalog
from sia_ingestion.http.base_client import RawResponse
from sia_ingestion.observability.logging import get_logger

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

logger = get_logger(__name__)


def _to_row(run_id: str, task_id: str | None, raw: RawResponse) -> dict:
    now = datetime.now(tz=UTC)
    return {
        "run_id": run_id,
        "task_id": task_id,
        "ingested_at": now,
        "endpoint": raw.endpoint,
        "request_method": raw.method,
        "request_url": raw.url,
        "request_params": json.dumps(raw.request_params, sort_keys=True, default=str),
        "request_hash": raw.request_hash,
        "http_status": int(raw.http_status),
        "payload": raw.payload_text,
        "payload_size_bytes": int(raw.payload_size_bytes),
        "error": raw.error,
        "ingest_date": now.date(),
    }


class BronzeWriter:
    def __init__(
        self,
        *,
        spark: SparkSession,
        uc: UnityCatalog,
        source: Literal["sra", "sia"],
        run_id: str,
        task_id: str | None = None,
    ) -> None:
        self.spark = spark
        self.uc = uc
        self.source = source
        self.run_id = run_id
        self.task_id = task_id
        self.fq_table = uc.fq("bronze", f"{source}_raw")

    def ensure_table(self) -> None:
        """Create the bronze raw table if it doesn't exist."""
        cols = (
            "run_id STRING NOT NULL, "
            "task_id STRING, "
            "ingested_at TIMESTAMP NOT NULL, "
            "endpoint STRING NOT NULL, "
            "request_method STRING NOT NULL, "
            "request_url STRING NOT NULL, "
            "request_params STRING NOT NULL, "
            "request_hash STRING NOT NULL, "
            "http_status INT NOT NULL, "
            "payload STRING, "
            "payload_size_bytes BIGINT NOT NULL, "
            "error STRING, "
            "ingest_date DATE NOT NULL"
        )
        self.spark.sql(
            f"CREATE TABLE IF NOT EXISTS {self.fq_table} ({cols}) "
            "USING DELTA "
            "PARTITIONED BY (ingest_date, endpoint)"
        )

    def write(self, responses: Iterable[RawResponse]) -> int:
        """Idempotently MERGE the given responses into the bronze raw table.

        Returns the number of new rows inserted (matched rows are no-ops).
        """
        rows = [_to_row(self.run_id, self.task_id, r) for r in responses]
        if not rows:
            return 0
        df = self.spark.createDataFrame(rows, schema=BRONZE_RAW_SCHEMA.resolve())
        staging_view = f"_bronze_stage_{self.source}_{self.run_id.replace('-', '')[:24]}"
        df.createOrReplaceTempView(staging_view)
        before = self.spark.sql(f"SELECT count(*) AS c FROM {self.fq_table}").collect()[0]["c"]
        self.spark.sql(
            f"""
            MERGE INTO {self.fq_table} t
            USING {staging_view} s
              ON t.run_id = s.run_id
             AND t.endpoint = s.endpoint
             AND t.request_hash = s.request_hash
            WHEN NOT MATCHED THEN INSERT *
            """
        )
        after = self.spark.sql(f"SELECT count(*) AS c FROM {self.fq_table}").collect()[0]["c"]
        inserted = int(after - before)
        logger.info(
            "bronze_write",
            extra={
                "event": "bronze_write",
                "table": self.fq_table,
                "run_id": self.run_id,
                "rows_offered": len(rows),
                "rows_inserted": inserted,
            },
        )
        return inserted


class RunMetricsWriter:
    """Writes one row per (run_id, source, endpoint) to silver.ingestion_runs."""

    def __init__(self, *, spark: SparkSession, uc: UnityCatalog) -> None:
        self.spark = spark
        self.uc = uc
        self.fq_table = uc.fq("silver", "ingestion_runs")

    def ensure_table(self) -> None:
        cols = (
            "run_id STRING NOT NULL, "
            "source STRING NOT NULL, "
            "endpoint STRING NOT NULL, "
            "started_at TIMESTAMP NOT NULL, "
            "finished_at TIMESTAMP, "
            "rows_landed INT, "
            "status STRING NOT NULL, "
            "error_count INT, "
            "error_message STRING"
        )
        self.spark.sql(
            f"CREATE TABLE IF NOT EXISTS {self.fq_table} ({cols}) USING DELTA"
        )

    def append(
        self,
        *,
        run_id: str,
        source: Literal["sra", "sia"],
        endpoint: str,
        started_at: datetime,
        finished_at: datetime,
        rows_landed: int,
        status: Literal["success", "partial", "failure"],
        error_count: int = 0,
        error_message: str | None = None,
    ) -> None:
        row = {
            "run_id": run_id,
            "source": source,
            "endpoint": endpoint,
            "started_at": started_at,
            "finished_at": finished_at,
            "rows_landed": int(rows_landed),
            "status": status,
            "error_count": int(error_count),
            "error_message": error_message,
        }
        df = self.spark.createDataFrame([row], schema=INGESTION_RUNS_SCHEMA.resolve())
        df.write.format("delta").mode("append").saveAsTable(self.fq_table)
