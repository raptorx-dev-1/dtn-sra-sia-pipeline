"""silver.sia_event_predictions — per-(event, geolevel) flattened predictions.

Schema is permissive: SIA Postman collection has no example response, so columns
are nullable and an extras catch-all preserves anything we don't yet model.
Tighten via PR after a week of live data.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from sia_ingestion.config.models import UnityCatalog

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def ensure_table(spark: SparkSession, uc: UnityCatalog) -> None:
    table = uc.fq("silver", "sia_event_predictions")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table} (
          run_id STRING NOT NULL,
          weather_event_id STRING NOT NULL,
          geolevel STRING NOT NULL,
          prediction_type STRING,
          geo_id STRING,
          geo_name STRING,
          prediction_datetime TIMESTAMP,
          prediction_value DOUBLE,
          baseline_value DOUBLE,
          confidence_low DOUBLE,
          confidence_high DOUBLE,
          model_run_at TIMESTAMP,
          payload_extras STRING,
          ingested_at TIMESTAMP NOT NULL
        ) USING DELTA
        """
    )


def upsert(spark: SparkSession, uc: UnityCatalog, run_id: str) -> int:
    """Land per-event predictions for `run_id` into silver.

    Implementation note: the response shape is unknown. We extract the path
    parameter (event id) and the geolevel query param from request_params, and
    stash the full payload string into payload_extras until schema is locked.
    """
    ensure_table(spark, uc)
    bronze = uc.fq("bronze", "sia_raw")
    table = uc.fq("silver", "sia_event_predictions")

    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW _sia_evtpred_src AS
        SELECT
          run_id,
          ingested_at,
          REGEXP_EXTRACT(GET_JSON_OBJECT(request_params, '$.path'),
                         '/event-predictions/(.+)$', 1) AS weather_event_id,
          GET_JSON_OBJECT(request_params, '$.query.geolevel') AS geolevel,
          GET_JSON_OBJECT(request_params, '$.query.predictionType') AS prediction_type,
          payload AS payload_extras
        FROM {bronze}
        WHERE endpoint = 'event_predictions'
          AND http_status = 200
          AND run_id = '{run_id}'
        """
    )
    spark.sql(
        f"""
        MERGE INTO {table} t
        USING _sia_evtpred_src s
          ON t.run_id = s.run_id
         AND t.weather_event_id = s.weather_event_id
         AND t.geolevel = s.geolevel
        WHEN MATCHED THEN UPDATE SET
          t.prediction_type = s.prediction_type,
          t.payload_extras = s.payload_extras,
          t.ingested_at = s.ingested_at
        WHEN NOT MATCHED THEN INSERT (
          run_id, weather_event_id, geolevel, prediction_type,
          payload_extras, ingested_at
        ) VALUES (
          s.run_id, s.weather_event_id, s.geolevel, s.prediction_type,
          s.payload_extras, s.ingested_at
        )
        """
    )
    rows = spark.sql(
        f"SELECT count(*) AS c FROM {table} WHERE run_id = '{run_id}'"
    ).collect()[0]["c"]
    return int(rows)
