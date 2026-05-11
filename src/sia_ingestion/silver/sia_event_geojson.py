"""silver.sia_event_geojson — per-feature event geometry rows.

Properties differ by geo_level so we keep them as JSON. Geometry is preserved
as a GeoJSON string so consumers can hand it to GIS tooling without re-fetch.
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
    table = uc.fq("silver", "sia_event_geojson")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table} (
          run_id STRING NOT NULL,
          weather_event_id STRING NOT NULL,
          geo_level STRING NOT NULL,
          feature_id STRING,
          geometry_type STRING,
          geometry_geojson STRING,
          properties_json STRING,
          ingested_at TIMESTAMP NOT NULL
        ) USING DELTA
        """
    )


def upsert(spark: SparkSession, uc: UnityCatalog, run_id: str) -> int:
    ensure_table(spark, uc)
    bronze = uc.fq("bronze", "sia_raw")
    table = uc.fq("silver", "sia_event_geojson")

    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW _sia_evt_geo_src AS
        SELECT
          run_id,
          ingested_at,
          REGEXP_EXTRACT(GET_JSON_OBJECT(request_params, '$.path'),
                         '/event-geojson/(.+)$', 1) AS weather_event_id,
          GET_JSON_OBJECT(request_params, '$.query.geoLevel') AS geo_level,
          payload AS payload_text
        FROM {bronze}
        WHERE endpoint = 'event_geojson'
          AND http_status = 200
          AND run_id = '{run_id}'
        """
    )
    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW _sia_evt_geo_flat AS
        SELECT
          run_id,
          weather_event_id,
          geo_level,
          feat.id AS feature_id,
          feat.geometry.type AS geometry_type,
          TO_JSON(feat.geometry) AS geometry_geojson,
          TO_JSON(feat.properties) AS properties_json,
          ingested_at
        FROM (
          SELECT
            run_id, ingested_at, weather_event_id, geo_level,
            FROM_JSON(payload_text, '{_FC_SCHEMA}') AS parsed
          FROM _sia_evt_geo_src
        )
        LATERAL VIEW EXPLODE(parsed.features) AS feat
        """
    )
    spark.sql(
        f"""
        MERGE INTO {table} t
        USING _sia_evt_geo_flat s
          ON t.run_id = s.run_id
         AND t.weather_event_id = s.weather_event_id
         AND t.geo_level = s.geo_level
         AND COALESCE(t.feature_id, '') = COALESCE(s.feature_id, '')
        WHEN MATCHED THEN UPDATE SET
          t.geometry_type = s.geometry_type,
          t.geometry_geojson = s.geometry_geojson,
          t.properties_json = s.properties_json,
          t.ingested_at = s.ingested_at
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    rows = spark.sql(
        f"SELECT count(*) AS c FROM {table} WHERE run_id = '{run_id}'"
    ).collect()[0]["c"]
    return int(rows)
