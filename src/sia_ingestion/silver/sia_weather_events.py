"""silver.sia_weather_events — event lifecycle table.

Event lifecycle:
  - First seen → INSERT with status='open', consecutive_misses=0.
  - Seen again → UPDATE last_seen_*, refresh latest_payload, reset misses to 0.
    If event was previously closed, re-open it (clear closed_at).
  - Not seen this run (status='open' but last_seen_run_id != current run) →
    increment consecutive_misses.
  - consecutive_misses >= close_after_missed_polls → status='closed', set
    closed_at = current_timestamp().

The MERGE is split into 4 statements for clarity and so each step's effect can
be inspected and unit-tested independently.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from sia_ingestion.config.models import UnityCatalog
from sia_ingestion.observability.logging import get_logger

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

logger = get_logger(__name__)


def ensure_table(spark: SparkSession, uc: UnityCatalog) -> None:
    table = uc.fq("silver", "sia_weather_events")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table} (
          weather_event_id STRING NOT NULL,
          first_seen_run_id STRING NOT NULL,
          first_seen_at TIMESTAMP NOT NULL,
          last_seen_run_id STRING NOT NULL,
          last_seen_at TIMESTAMP NOT NULL,
          consecutive_misses INT NOT NULL,
          status STRING NOT NULL,
          closed_at TIMESTAMP,
          latest_payload STRING,
          latest_payload_at TIMESTAMP NOT NULL
        ) USING DELTA
        """
    )


def upsert_lifecycle(
    spark: SparkSession,
    uc: UnityCatalog,
    *,
    run_id: str,
    close_after_missed_polls: int,
) -> dict[str, int]:
    """Run the 4-statement lifecycle update for `run_id`.

    Returns a small metrics dict with counts per state transition.
    """
    ensure_table(spark, uc)
    bronze = uc.fq("bronze", "sia_raw")
    table = uc.fq("silver", "sia_weather_events")

    # Source view: events seen in this run's /weather-events landings.
    # Postman gives no schema so we extract id values defensively from any
    # element that exposes one of the common id field names.
    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW _sia_events_src AS
        WITH raw AS (
          SELECT run_id, ingested_at, payload
          FROM {bronze}
          WHERE endpoint = 'weather_events'
            AND http_status = 200
            AND run_id = '{run_id}'
        ),
        parsed AS (
          SELECT
            r.run_id,
            r.ingested_at,
            COALESCE(
              FROM_JSON(r.payload, 'array<map<string,string>>'),
              FROM_JSON(GET_JSON_OBJECT(r.payload, '$.events'), 'array<map<string,string>>'),
              FROM_JSON(GET_JSON_OBJECT(r.payload, '$.weatherEvents'), 'array<map<string,string>>'),
              FROM_JSON(GET_JSON_OBJECT(r.payload, '$.data'), 'array<map<string,string>>')
            ) AS items,
            r.payload
          FROM raw r
        ),
        exploded AS (
          SELECT
            run_id,
            ingested_at,
            payload,
            item
          FROM parsed
          LATERAL VIEW EXPLODE(items) AS item
        )
        SELECT
          run_id,
          ingested_at,
          payload,
          COALESCE(
            item['weatherEventId'],
            item['weather_event_id'],
            item['id'],
            item['eventId'],
            item['event_id']
          ) AS weather_event_id
        FROM exploded
        WHERE COALESCE(
          item['weatherEventId'],
          item['weather_event_id'],
          item['id'],
          item['eventId'],
          item['event_id']
        ) IS NOT NULL
        """
    )

    # Per-event distinct snapshot for this run (latest ingested_at wins).
    spark.sql(
        """
        CREATE OR REPLACE TEMP VIEW _sia_events_dedup AS
        SELECT weather_event_id, run_id, ingested_at, payload
        FROM (
          SELECT
            *,
            ROW_NUMBER() OVER (PARTITION BY weather_event_id ORDER BY ingested_at DESC) AS rn
          FROM _sia_events_src
        )
        WHERE rn = 1
        """
    )

    # Statement 1: MERGE — open new events, refresh existing ones.
    spark.sql(
        f"""
        MERGE INTO {table} t
        USING _sia_events_dedup s
          ON t.weather_event_id = s.weather_event_id
        WHEN MATCHED THEN UPDATE SET
          t.last_seen_run_id = s.run_id,
          t.last_seen_at = s.ingested_at,
          t.consecutive_misses = 0,
          t.status = 'open',
          t.closed_at = NULL,
          t.latest_payload = s.payload,
          t.latest_payload_at = s.ingested_at
        WHEN NOT MATCHED THEN INSERT (
          weather_event_id,
          first_seen_run_id, first_seen_at,
          last_seen_run_id, last_seen_at,
          consecutive_misses, status, closed_at,
          latest_payload, latest_payload_at
        ) VALUES (
          s.weather_event_id,
          s.run_id, s.ingested_at,
          s.run_id, s.ingested_at,
          0, 'open', NULL,
          s.payload, s.ingested_at
        )
        """
    )

    # Statement 2: increment misses for open rows not seen this run.
    spark.sql(
        f"""
        UPDATE {table}
        SET consecutive_misses = consecutive_misses + 1
        WHERE status = 'open' AND last_seen_run_id <> '{run_id}'
        """
    )

    # Statement 3: close events that have crossed the threshold.
    spark.sql(
        f"""
        UPDATE {table}
        SET status = 'closed', closed_at = current_timestamp()
        WHERE status = 'open' AND consecutive_misses >= {int(close_after_missed_polls)}
        """
    )

    metrics_row = spark.sql(
        f"""
        SELECT
          SUM(CASE WHEN status = 'open' THEN 1 ELSE 0 END) AS open_count,
          SUM(CASE WHEN status = 'closed' THEN 1 ELSE 0 END) AS closed_count,
          SUM(CASE WHEN last_seen_run_id = '{run_id}' THEN 1 ELSE 0 END) AS seen_this_run
        FROM {table}
        """
    ).collect()[0]
    metrics = {
        "open_count": int(metrics_row["open_count"] or 0),
        "closed_count": int(metrics_row["closed_count"] or 0),
        "seen_this_run": int(metrics_row["seen_this_run"] or 0),
    }
    logger.info(
        "silver_sia_lifecycle",
        extra={"event": "silver_sia_lifecycle", "run_id": run_id, **metrics},
    )
    return metrics
