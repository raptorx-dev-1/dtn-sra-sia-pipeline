"""Shared Spark schemas for bronze tables.

One *_raw table per source (sra, sia) with an `endpoint` discriminator. All
endpoints share the same shape, so silver transforms always start with
`WHERE endpoint = '...'`.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from pyspark.sql.types import StructType


def _build_bronze_schema() -> StructType:
    from pyspark.sql.types import (
        DateType,
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    return StructType(
        [
            StructField("run_id", StringType(), nullable=False),
            StructField("task_id", StringType(), nullable=True),
            StructField("ingested_at", TimestampType(), nullable=False),
            StructField("endpoint", StringType(), nullable=False),
            StructField("request_method", StringType(), nullable=False),
            StructField("request_url", StringType(), nullable=False),
            StructField("request_params", StringType(), nullable=False),  # JSON-encoded
            StructField("request_hash", StringType(), nullable=False),
            StructField("http_status", IntegerType(), nullable=False),
            StructField("payload", StringType(), nullable=True),
            StructField("payload_size_bytes", LongType(), nullable=False),
            StructField("error", StringType(), nullable=True),
            StructField("ingest_date", DateType(), nullable=False),
        ]
    )


def _build_ingestion_runs_schema() -> StructType:
    from pyspark.sql.types import (
        IntegerType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    return StructType(
        [
            StructField("run_id", StringType(), nullable=False),
            StructField("source", StringType(), nullable=False),  # sra | sia
            StructField("endpoint", StringType(), nullable=False),
            StructField("started_at", TimestampType(), nullable=False),
            StructField("finished_at", TimestampType(), nullable=True),
            StructField("rows_landed", IntegerType(), nullable=True),
            StructField("status", StringType(), nullable=False),  # success | partial | failure
            StructField("error_count", IntegerType(), nullable=True),
            StructField("error_message", StringType(), nullable=True),
        ]
    )


# Module-level singletons (cheap to compute, but built lazily so non-Spark code
# paths don't pay for pyspark import).
class _LazySchema:
    def __init__(self, builder):
        self._builder = builder
        self._cached = None

    def __getattr__(self, name):
        if self._cached is None:
            self._cached = self._builder()
        return getattr(self._cached, name)

    def resolve(self):
        if self._cached is None:
            self._cached = self._builder()
        return self._cached


BRONZE_RAW_SCHEMA = _LazySchema(_build_bronze_schema)
INGESTION_RUNS_SCHEMA = _LazySchema(_build_ingestion_runs_schema)


def bronze_table_name(source: Literal["sra", "sia"]) -> str:
    """Return the unqualified bronze raw table name for a source."""
    return f"{source}_raw"
