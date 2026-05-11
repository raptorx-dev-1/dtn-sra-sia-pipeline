"""silver.sia_similar_storms — historical similar storms per event.

Schema is permissive (no documented response). Tighten after live observation.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from sia_ingestion.config.models import UnityCatalog

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def ensure_table(spark: SparkSession, uc: UnityCatalog) -> None:
    table = uc.fq("silver", "sia_similar_storms")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table} (
          run_id STRING NOT NULL,
          weather_event_id STRING NOT NULL,
          territory_id STRING,
          payload_extras STRING,
          ingested_at TIMESTAMP NOT NULL
        ) USING DELTA
        """
    )


def upsert(spark: SparkSession, uc: UnityCatalog, run_id: str) -> int:
    ensure_table(spark, uc)
    bronze = uc.fq("bronze", "sia_raw")
    table = uc.fq("silver", "sia_similar_storms")

    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW _sia_similar_src AS
        SELECT
          run_id,
          ingested_at,
          REGEXP_EXTRACT(GET_JSON_OBJECT(request_params, '$.path'),
                         '/similar-storms/(.+)$', 1) AS weather_event_id,
          GET_JSON_OBJECT(request_params, '$.query.territoryId') AS territory_id,
          payload AS payload_extras
        FROM {bronze}
        WHERE endpoint = 'similar_storms'
          AND http_status = 200
          AND run_id = '{run_id}'
        """
    )
    spark.sql(
        f"""
        MERGE INTO {table} t
        USING _sia_similar_src s
          ON t.run_id = s.run_id
         AND t.weather_event_id = s.weather_event_id
         AND COALESCE(t.territory_id, '') = COALESCE(s.territory_id, '')
        WHEN MATCHED THEN UPDATE SET
          t.payload_extras = s.payload_extras,
          t.ingested_at = s.ingested_at
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    rows = spark.sql(
        f"SELECT count(*) AS c FROM {table} WHERE run_id = '{run_id}'"
    ).collect()[0]["c"]
    return int(rows)
