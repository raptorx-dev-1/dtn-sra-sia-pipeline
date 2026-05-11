"""gold.region_risk_summary — daily, per-region roll-up of SRA predictions.

Joins silver.sra_predictions to silver.sra_fips_dim (for population) and back to
the region the prediction was pulled under. Latest gfs_datetime per
(prediction_date, region, prediction_type) wins.

Scaffold table — expand based on consumer needs.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from sia_ingestion.config.models import UnityCatalog

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def ensure_table(spark: SparkSession, uc: UnityCatalog) -> None:
    table = uc.fq("gold", "region_risk_summary")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table} (
          prediction_date DATE NOT NULL,
          region_name STRING NOT NULL,
          prediction_type STRING NOT NULL,
          gfs_datetime TIMESTAMP,
          total_population BIGINT,
          population_weighted_risk DOUBLE,
          peak_hour_value DOUBLE,
          peak_hour_at TIMESTAMP,
          county_count INT,
          built_at TIMESTAMP NOT NULL
        ) USING DELTA
        PARTITIONED BY (prediction_date)
        """
    )


def rebuild(spark: SparkSession, uc: UnityCatalog) -> int:
    """Recompute the daily summary for the most recent 14 days of predictions.

    Cheap to recompute and avoids drift if upstream silver fills in late.
    """
    ensure_table(spark, uc)
    pred = uc.fq("silver", "sra_predictions")
    fips = uc.fq("silver", "sra_fips_dim")
    table = uc.fq("gold", "region_risk_summary")

    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW _gold_rrs_src AS
        WITH base AS (
          SELECT
            CAST(p.prediction_datetime AS DATE) AS prediction_date,
            p.region_pulled AS region_name,
            p.prediction_type,
            p.gfs_datetime,
            p.fed_id,
            p.prediction_value,
            p.prediction_datetime,
            COALESCE(f.population, 0) AS population
          FROM {pred} p
          LEFT JOIN {fips} f ON f.fed_id = p.fed_id
          WHERE p.prediction_datetime >= current_timestamp() - INTERVAL 14 DAYS
            AND p.region_pulled IS NOT NULL
        ),
        latest_gfs AS (
          SELECT
            prediction_date, region_name, prediction_type,
            MAX(gfs_datetime) AS gfs_datetime
          FROM base
          GROUP BY 1, 2, 3
        ),
        scoped AS (
          SELECT b.*
          FROM base b
          JOIN latest_gfs l USING (prediction_date, region_name, prediction_type, gfs_datetime)
        ),
        hourly_peaks AS (
          SELECT
            prediction_date, region_name, prediction_type, gfs_datetime,
            prediction_datetime, prediction_value,
            ROW_NUMBER() OVER (
              PARTITION BY prediction_date, region_name, prediction_type, gfs_datetime
              ORDER BY prediction_value DESC, prediction_datetime ASC
            ) AS rn
          FROM scoped
        ),
        peak AS (
          SELECT prediction_date, region_name, prediction_type, gfs_datetime,
                 prediction_value AS peak_hour_value, prediction_datetime AS peak_hour_at
          FROM hourly_peaks WHERE rn = 1
        ),
        agg AS (
          SELECT
            prediction_date, region_name, prediction_type, gfs_datetime,
            SUM(population) AS total_population,
            CASE WHEN SUM(population) > 0
                 THEN SUM(prediction_value * population) / SUM(population)
                 ELSE NULL END AS population_weighted_risk,
            COUNT(DISTINCT fed_id) AS county_count
          FROM scoped
          GROUP BY 1, 2, 3, 4
        )
        SELECT
          a.prediction_date, a.region_name, a.prediction_type, a.gfs_datetime,
          a.total_population, a.population_weighted_risk,
          p.peak_hour_value, p.peak_hour_at,
          a.county_count,
          current_timestamp() AS built_at
        FROM agg a
        JOIN peak p USING (prediction_date, region_name, prediction_type, gfs_datetime)
        """
    )
    spark.sql(
        f"""
        MERGE INTO {table} t
        USING _gold_rrs_src s
          ON t.prediction_date = s.prediction_date
         AND t.region_name = s.region_name
         AND t.prediction_type = s.prediction_type
        WHEN MATCHED THEN UPDATE SET
          t.gfs_datetime = s.gfs_datetime,
          t.total_population = s.total_population,
          t.population_weighted_risk = s.population_weighted_risk,
          t.peak_hour_value = s.peak_hour_value,
          t.peak_hour_at = s.peak_hour_at,
          t.county_count = s.county_count,
          t.built_at = s.built_at
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    rows = spark.sql(f"SELECT count(*) AS c FROM {table}").collect()[0]["c"]
    return int(rows)
