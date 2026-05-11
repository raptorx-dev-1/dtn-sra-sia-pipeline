"""SRA reference dimension tables: regions, fips."""

from __future__ import annotations

from typing import TYPE_CHECKING

from sia_ingestion.config.models import UnityCatalog
from sia_ingestion.observability.logging import get_logger

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

logger = get_logger(__name__)


def ensure_regions_dim(spark: SparkSession, uc: UnityCatalog) -> None:
    table = uc.fq("silver", "sra_regions_dim")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table} (
          region_name STRING NOT NULL,
          first_seen_at TIMESTAMP NOT NULL,
          last_seen_at TIMESTAMP NOT NULL,
          is_current BOOLEAN NOT NULL
        ) USING DELTA
        """
    )


def ensure_fips_dim(spark: SparkSession, uc: UnityCatalog) -> None:
    table = uc.fq("silver", "sra_fips_dim")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table} (
          fed_id STRING NOT NULL,
          fed_name STRING,
          fed_parent_id STRING,
          fed_parent_name STRING,
          fed_parent_abbreviation STRING,
          substation_count INT,
          population BIGINT,
          total_area_sq_mi DOUBLE,
          source_region STRING,
          last_updated_at TIMESTAMP NOT NULL
        ) USING DELTA
        """
    )


def upsert_regions_dim(spark: SparkSession, uc: UnityCatalog, run_id: str) -> int:
    """Refresh sra_regions_dim from this run's bronze 'regions' rows."""
    ensure_regions_dim(spark, uc)
    bronze = uc.fq("bronze", "sra_raw")
    table = uc.fq("silver", "sra_regions_dim")
    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW _sra_regions_src AS
        SELECT
          region_name,
          MIN(ingested_at) AS first_seen_at,
          MAX(ingested_at) AS last_seen_at
        FROM (
          SELECT
            ingested_at,
            EXPLODE(FROM_JSON(payload, 'array<string>')) AS region_name
          FROM {bronze}
          WHERE endpoint = 'regions'
            AND http_status = 200
            AND run_id = '{run_id}'
        )
        GROUP BY region_name
        """
    )
    spark.sql(
        f"""
        MERGE INTO {table} t
        USING _sra_regions_src s
          ON t.region_name = s.region_name
        WHEN MATCHED THEN UPDATE SET
          t.last_seen_at = GREATEST(t.last_seen_at, s.last_seen_at),
          t.is_current = TRUE
        WHEN NOT MATCHED THEN INSERT
          (region_name, first_seen_at, last_seen_at, is_current)
          VALUES (s.region_name, s.first_seen_at, s.last_seen_at, TRUE)
        """
    )
    spark.sql(
        f"""
        UPDATE {table}
        SET is_current = FALSE
        WHERE region_name NOT IN (SELECT region_name FROM _sra_regions_src)
          AND is_current = TRUE
        """
    )
    rows = spark.sql(f"SELECT count(*) AS c FROM {table}").collect()[0]["c"]
    logger.info(
        "silver_regions_dim_upserted",
        extra={"event": "silver_upsert", "table": table, "rows_total": int(rows)},
    )
    return int(rows)


def upsert_fips_dim(spark: SparkSession, uc: UnityCatalog, run_id: str) -> int:
    """Refresh sra_fips_dim from this run's bronze 'fips_by_region' rows."""
    ensure_fips_dim(spark, uc)
    bronze = uc.fq("bronze", "sra_raw")
    table = uc.fq("silver", "sra_fips_dim")
    fips_struct_schema = (
        "array<struct<"
        "fedId:string,"
        "fedName:string,"
        "fedParentId:string,"
        "fedParentName:string,"
        "fedParentAbbreviation:string,"
        "substationCount:int,"
        "population:bigint,"
        "totalArea:double"
        ">>"
    )
    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW _sra_fips_src AS
        SELECT
          f.fedId AS fed_id,
          f.fedName AS fed_name,
          f.fedParentId AS fed_parent_id,
          f.fedParentName AS fed_parent_name,
          f.fedParentAbbreviation AS fed_parent_abbreviation,
          f.substationCount AS substation_count,
          f.population AS population,
          f.totalArea AS total_area_sq_mi,
          GET_JSON_OBJECT(request_params, '$.path') AS source_path,
          ingested_at
        FROM (
          SELECT
            ingested_at,
            request_params,
            EXPLODE(FROM_JSON(payload, '{fips_struct_schema}')) AS f
          FROM {bronze}
          WHERE endpoint = 'fips_by_region'
            AND http_status = 200
            AND run_id = '{run_id}'
        )
        WHERE f.fedId IS NOT NULL
        """
    )
    spark.sql(
        """
        CREATE OR REPLACE TEMP VIEW _sra_fips_dedup AS
        SELECT *
        FROM (
          SELECT
            *,
            ROW_NUMBER() OVER (PARTITION BY fed_id ORDER BY ingested_at DESC) AS rn
          FROM _sra_fips_src
        )
        WHERE rn = 1
        """
    )
    spark.sql(
        f"""
        MERGE INTO {table} t
        USING _sra_fips_dedup s
          ON t.fed_id = s.fed_id
        WHEN MATCHED THEN UPDATE SET
          t.fed_name = s.fed_name,
          t.fed_parent_id = s.fed_parent_id,
          t.fed_parent_name = s.fed_parent_name,
          t.fed_parent_abbreviation = s.fed_parent_abbreviation,
          t.substation_count = s.substation_count,
          t.population = s.population,
          t.total_area_sq_mi = s.total_area_sq_mi,
          t.source_region = s.source_path,
          t.last_updated_at = s.ingested_at
        WHEN NOT MATCHED THEN INSERT (
          fed_id, fed_name, fed_parent_id, fed_parent_name,
          fed_parent_abbreviation, substation_count, population,
          total_area_sq_mi, source_region, last_updated_at
        ) VALUES (
          s.fed_id, s.fed_name, s.fed_parent_id, s.fed_parent_name,
          s.fed_parent_abbreviation, s.substation_count, s.population,
          s.total_area_sq_mi, s.source_path, s.ingested_at
        )
        """
    )
    rows = spark.sql(f"SELECT count(*) AS c FROM {table}").collect()[0]["c"]
    logger.info(
        "silver_fips_dim_upserted",
        extra={"event": "silver_upsert", "table": table, "rows_total": int(rows)},
    )
    return int(rows)
