"""silver.sia_service_area_geojson — service-area FeatureCollection rows.

One row per (geolevel, feature_id) with current geometry. SCD-1.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from sia_ingestion.config.models import UnityCatalog

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

_FC_SCHEMA = (
    "struct<"
    "type:string,"
    "features:array<struct<"
    "  type:string,"
    "  id:string,"
    "  geometry:struct<type:string>,"
    "  properties:map<string,string>"
    ">>"
    ">"
)


def ensure_table(spark: SparkSession, uc: UnityCatalog) -> None:
    table = uc.fq("silver", "sia_service_area_geojson")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table} (
          geolevel STRING NOT NULL,
          feature_id STRING NOT NULL,
          geometry_type STRING,
          geometry_geojson STRING,
          properties_json STRING,
          last_updated_at TIMESTAMP NOT NULL,
          last_run_id STRING NOT NULL
        ) USING DELTA
        """
    )


def upsert(spark: SparkSession, uc: UnityCatalog, run_id: str) -> int:
    ensure_table(spark, uc)
    bronze = uc.fq("bronze", "sia_raw")
    table = uc.fq("silver", "sia_service_area_geojson")

    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW _sia_sa_src AS
        SELECT
          run_id,
          ingested_at,
          GET_JSON_OBJECT(request_params, '$.query.geolevel') AS geolevel,
          payload AS payload_text
        FROM {bronze}
        WHERE endpoint = 'service_area_geojson'
          AND http_status = 200
          AND run_id = '{run_id}'
        """
    )
    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW _sia_sa_flat AS
        SELECT
          run_id,
          geolevel,
          feat.id AS feature_id,
          feat.geometry.type AS geometry_type,
          TO_JSON(feat.geometry) AS geometry_geojson,
          TO_JSON(feat.properties) AS properties_json,
          ingested_at
        FROM (
          SELECT
            run_id, ingested_at, geolevel,
            FROM_JSON(payload_text, '{_FC_SCHEMA}') AS parsed
          FROM _sia_sa_src
        )
        LATERAL VIEW EXPLODE(parsed.features) AS feat
        WHERE feat.id IS NOT NULL
        """
    )
    spark.sql(
        f"""
        MERGE INTO {table} t
        USING _sia_sa_flat s
          ON t.geolevel = s.geolevel
         AND t.feature_id = s.feature_id
        WHEN MATCHED THEN UPDATE SET
          t.geometry_type = s.geometry_type,
          t.geometry_geojson = s.geometry_geojson,
          t.properties_json = s.properties_json,
          t.last_updated_at = s.ingested_at,
          t.last_run_id = s.run_id
        WHEN NOT MATCHED THEN INSERT (
          geolevel, feature_id, geometry_type, geometry_geojson,
          properties_json, last_updated_at, last_run_id
        ) VALUES (
          s.geolevel, s.feature_id, s.geometry_type, s.geometry_geojson,
          s.properties_json, s.ingested_at, s.run_id
        )
        """
    )
    rows = spark.sql(f"SELECT count(*) AS c FROM {table}").collect()[0]["c"]
    return int(rows)
