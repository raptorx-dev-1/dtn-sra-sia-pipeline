"""silver.sia_hourly_predictions — schema TBD-from-response.

Stash payload until live data lets us settle on a schema.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from sia_ingestion.config.models import UnityCatalog

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def ensure_table(spark: SparkSession, uc: UnityCatalog) -> None:
    table = uc.fq("silver", "sia_hourly_predictions")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table} (
          run_id STRING NOT NULL,
          prediction_type STRING,
          payload_extras STRING,
          ingested_at TIMESTAMP NOT NULL
        ) USING DELTA
        """
    )


def upsert(spark: SparkSession, uc: UnityCatalog, run_id: str) -> int:
    ensure_table(spark, uc)
    bronze = uc.fq("bronze", "sia_raw")
    table = uc.fq("silver", "sia_hourly_predictions")
    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW _sia_hourly_src AS
        SELECT
          run_id,
          GET_JSON_OBJECT(request_params, '$.query.predictionType') AS prediction_type,
          payload AS payload_extras,
          ingested_at
        FROM {bronze}
        WHERE endpoint = 'hourly_predictions'
          AND http_status = 200
          AND run_id = '{run_id}'
        """
    )
    spark.sql(
        f"""
        MERGE INTO {table} t
        USING _sia_hourly_src s
          ON t.run_id = s.run_id AND t.ingested_at = s.ingested_at
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    rows = spark.sql(
        f"SELECT count(*) AS c FROM {table} WHERE run_id = '{run_id}'"
    ).collect()[0]["c"]
    return int(rows)
