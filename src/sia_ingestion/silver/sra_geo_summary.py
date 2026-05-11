"""silver.sra_geo_summary — feature properties (no geometry coords).

Bronze payload is a GeoJSON FeatureCollection. We keep per-feature properties
keyed by (run_id, fed_id, prediction_type, gfs_datetime); geometry stays in
bronze where it can be replayed.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from sia_ingestion.config.models import UnityCatalog

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

_FEATURE_SCHEMA = (
    "struct<"
    "type:string,"
    "features:array<struct<"
    "  type:string,"
    "  id:string,"
    "  properties:struct<"
    "    fedId:string,"
    "    fedName:string,"
    "    fedParentName:string,"
    "    fedParentAbbreviation:string,"
    "    prediction:double"
    "  >"
    ">>"
    ">"
)


def ensure_table(spark: SparkSession, uc: UnityCatalog) -> None:
    table = uc.fq("silver", "sra_geo_summary")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table} (
          run_id STRING NOT NULL,
          fed_id STRING NOT NULL,
          fed_name STRING,
          fed_parent_name STRING,
          fed_parent_abbreviation STRING,
          prediction_type STRING NOT NULL,
          gfs_datetime TIMESTAMP,
          prediction_value DOUBLE,
          ingested_at TIMESTAMP NOT NULL
        ) USING DELTA
        """
    )


def upsert(spark: SparkSession, uc: UnityCatalog, run_id: str) -> int:
    ensure_table(spark, uc)
    bronze = uc.fq("bronze", "sra_raw")
    table = uc.fq("silver", "sra_geo_summary")

    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW _sra_geo_src AS
        SELECT
          run_id,
          ingested_at,
          GET_JSON_OBJECT(request_params, '$.query.predictionType') AS prediction_type,
          parsed.features AS feats
        FROM (
          SELECT
            run_id,
            ingested_at,
            request_params,
            FROM_JSON(payload, '{_FEATURE_SCHEMA}') AS parsed
          FROM {bronze}
          WHERE endpoint = 'geo_summary'
            AND http_status = 200
            AND run_id = '{run_id}'
        )
        """
    )
    spark.sql(
        """
        CREATE OR REPLACE TEMP VIEW _sra_geo_flat AS
        SELECT
          run_id,
          feat.properties.fedId AS fed_id,
          feat.properties.fedName AS fed_name,
          feat.properties.fedParentName AS fed_parent_name,
          feat.properties.fedParentAbbreviation AS fed_parent_abbreviation,
          prediction_type,
          CAST(NULL AS TIMESTAMP) AS gfs_datetime,
          feat.properties.prediction AS prediction_value,
          ingested_at
        FROM _sra_geo_src
        LATERAL VIEW EXPLODE(feats) AS feat
        WHERE feat.properties.fedId IS NOT NULL
        """
    )
    spark.sql(
        f"""
        MERGE INTO {table} t
        USING _sra_geo_flat s
          ON t.run_id = s.run_id
         AND t.fed_id = s.fed_id
         AND t.prediction_type = s.prediction_type
        WHEN MATCHED THEN UPDATE SET
          t.fed_name = s.fed_name,
          t.fed_parent_name = s.fed_parent_name,
          t.fed_parent_abbreviation = s.fed_parent_abbreviation,
          t.prediction_value = s.prediction_value,
          t.ingested_at = s.ingested_at
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    rows = spark.sql(
        f"SELECT count(*) AS c FROM {table} WHERE run_id = '{run_id}'"
    ).collect()[0]["c"]
    return int(rows)
