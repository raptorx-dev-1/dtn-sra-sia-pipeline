"""gold.active_storm_events — open SIA events joined to latest predictions snapshot.

Scaffold table; refresh as the silver SIA tables stabilize.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from sia_ingestion.config.models import UnityCatalog

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def ensure_table(spark: SparkSession, uc: UnityCatalog) -> None:
    table = uc.fq("gold", "active_storm_events")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table} (
          weather_event_id STRING NOT NULL,
          first_seen_at TIMESTAMP,
          last_seen_at TIMESTAMP,
          consecutive_misses INT,
          latest_payload STRING,
          latest_predictions_payload STRING,
          built_at TIMESTAMP NOT NULL
        ) USING DELTA
        """
    )


def rebuild(spark: SparkSession, uc: UnityCatalog) -> int:
    ensure_table(spark, uc)
    events = uc.fq("silver", "sia_weather_events")
    preds = uc.fq("silver", "sia_event_predictions")
    table = uc.fq("gold", "active_storm_events")

    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW _gold_active_src AS
        WITH latest_preds AS (
          SELECT weather_event_id, payload_extras AS latest_predictions_payload, ingested_at,
                 ROW_NUMBER() OVER (PARTITION BY weather_event_id ORDER BY ingested_at DESC) AS rn
          FROM {preds}
        )
        SELECT
          e.weather_event_id,
          e.first_seen_at,
          e.last_seen_at,
          e.consecutive_misses,
          e.latest_payload,
          lp.latest_predictions_payload,
          current_timestamp() AS built_at
        FROM {events} e
        LEFT JOIN latest_preds lp
          ON lp.weather_event_id = e.weather_event_id AND lp.rn = 1
        WHERE e.status = 'open'
        """
    )
    spark.sql(f"DELETE FROM {table}")
    spark.sql(f"INSERT INTO {table} SELECT * FROM _gold_active_src")
    rows = spark.sql(f"SELECT count(*) AS c FROM {table}").collect()[0]["c"]
    return int(rows)
