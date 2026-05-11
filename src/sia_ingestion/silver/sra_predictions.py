"""silver.sra_predictions — flatten the nested hourly prediction array.

Bronze payload shape (per docs):
[
  {
    "fips": {"fedId": "...", ...},
    "gfsDateTime": "2023-05-30T18:00",
    "predictionType": "risk-index",
    "weightingAlgorithm": "substation",
    "weight": 50,
    "predictions": [
      {"predictionDateTime": "2023-05-30T19:00", "prediction": 7, "base": 4},
      ...
    ]
  },
  ...
]

PK = (fed_id, prediction_type, gfs_datetime, prediction_datetime).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from sia_ingestion.config.models import UnityCatalog
from sia_ingestion.observability.logging import get_logger

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

logger = get_logger(__name__)

_PREDICTIONS_SCHEMA = (
    "array<struct<"
    "fips:struct<"
    "  fedId:string,"
    "  fedName:string,"
    "  fedParentId:string,"
    "  fedParentName:string,"
    "  fedParentAbbreviation:string,"
    "  substationCount:int,"
    "  population:bigint,"
    "  totalArea:double"
    ">,"
    "gfsDateTime:string,"
    "predictionType:string,"
    "weightingAlgorithm:string,"
    "weight:double,"
    "predictions:array<struct<"
    "  predictionDateTime:string,"
    "  prediction:double,"
    "  base:double"
    ">>"
    ">>"
)


def ensure_table(spark: SparkSession, uc: UnityCatalog) -> None:
    table = uc.fq("silver", "sra_predictions")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table} (
          run_id STRING NOT NULL,
          fed_id STRING NOT NULL,
          prediction_type STRING NOT NULL,
          gfs_datetime TIMESTAMP NOT NULL,
          prediction_datetime TIMESTAMP NOT NULL,
          prediction_value DOUBLE,
          baseline_value DOUBLE,
          weighting_algorithm STRING,
          weight DOUBLE,
          region_pulled STRING,
          ingested_at TIMESTAMP NOT NULL,
          prediction_date DATE NOT NULL
        ) USING DELTA
        PARTITIONED BY (prediction_date)
        """
    )


def upsert(spark: SparkSession, uc: UnityCatalog, run_id: str) -> int:
    """Build silver.sra_predictions from this run's bronze 'predictions' rows."""
    ensure_table(spark, uc)
    bronze = uc.fq("bronze", "sra_raw")
    table = uc.fq("silver", "sra_predictions")

    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW _sra_pred_src AS
        SELECT
          run_id,
          ingested_at,
          GET_JSON_OBJECT(request_params, '$.query.regionName') AS region_pulled,
          item.fips.fedId AS fed_id,
          item.predictionType AS prediction_type,
          CAST(item.gfsDateTime AS TIMESTAMP) AS gfs_datetime,
          item.weightingAlgorithm AS weighting_algorithm,
          item.weight AS weight,
          hourly.predictionDateTime AS prediction_dt_str,
          hourly.prediction AS prediction_value,
          hourly.base AS baseline_value
        FROM (
          SELECT
            run_id,
            ingested_at,
            request_params,
            EXPLODE(FROM_JSON(payload, '{_PREDICTIONS_SCHEMA}')) AS item
          FROM {bronze}
          WHERE endpoint = 'predictions'
            AND http_status = 200
            AND run_id = '{run_id}'
        )
        LATERAL VIEW EXPLODE(item.predictions) AS hourly
        WHERE item.fips.fedId IS NOT NULL AND hourly.predictionDateTime IS NOT NULL
        """
    )
    spark.sql(
        """
        CREATE OR REPLACE TEMP VIEW _sra_pred_dedup AS
        SELECT
          run_id,
          fed_id,
          prediction_type,
          gfs_datetime,
          CAST(prediction_dt_str AS TIMESTAMP) AS prediction_datetime,
          CAST(CAST(prediction_dt_str AS TIMESTAMP) AS DATE) AS prediction_date,
          prediction_value,
          baseline_value,
          weighting_algorithm,
          weight,
          region_pulled,
          ingested_at
        FROM (
          SELECT
            *,
            ROW_NUMBER() OVER (
              PARTITION BY fed_id, prediction_type, gfs_datetime, prediction_dt_str
              ORDER BY ingested_at DESC
            ) AS rn
          FROM _sra_pred_src
        )
        WHERE rn = 1
        """
    )
    spark.sql(
        f"""
        MERGE INTO {table} t
        USING _sra_pred_dedup s
          ON t.fed_id = s.fed_id
         AND t.prediction_type = s.prediction_type
         AND t.gfs_datetime = s.gfs_datetime
         AND t.prediction_datetime = s.prediction_datetime
        WHEN MATCHED AND s.ingested_at >= t.ingested_at THEN UPDATE SET
          t.run_id = s.run_id,
          t.prediction_value = s.prediction_value,
          t.baseline_value = s.baseline_value,
          t.weighting_algorithm = s.weighting_algorithm,
          t.weight = s.weight,
          t.region_pulled = s.region_pulled,
          t.ingested_at = s.ingested_at
        WHEN NOT MATCHED THEN INSERT (
          run_id, fed_id, prediction_type, gfs_datetime, prediction_datetime,
          prediction_value, baseline_value, weighting_algorithm, weight,
          region_pulled, ingested_at, prediction_date
        ) VALUES (
          s.run_id, s.fed_id, s.prediction_type, s.gfs_datetime, s.prediction_datetime,
          s.prediction_value, s.baseline_value, s.weighting_algorithm, s.weight,
          s.region_pulled, s.ingested_at, s.prediction_date
        )
        """
    )
    rows = spark.sql(
        f"SELECT count(*) AS c FROM {table} WHERE run_id = '{run_id}'"
    ).collect()[0]["c"]
    logger.info(
        "silver_sra_predictions_upserted",
        extra={"event": "silver_upsert", "table": table, "run_id": run_id, "rows_for_run": int(rows)},
    )
    return int(rows)
