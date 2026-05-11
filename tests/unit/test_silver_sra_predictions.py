"""silver.sra_predictions — flatten the nested hourly array correctly."""

from __future__ import annotations

import json

import pytest

from sia_ingestion.bronze.writer import BronzeWriter
from sia_ingestion.config.models import MedallionSchemas, UnityCatalog
from sia_ingestion.http.base_client import RawResponse
from sia_ingestion.silver import sra_predictions


def _uc(test_catalog) -> UnityCatalog:
    return UnityCatalog(
        catalog=test_catalog["catalog"],
        schemas=MedallionSchemas(
            bronze=test_catalog["bronze"],
            silver=test_catalog["silver"],
            gold=test_catalog["gold"],
        ),
    )


def _land_predictions(spark, uc, run_id: str, payload: list[dict], region_name: str) -> None:
    text = json.dumps(payload)
    raw = RawResponse(
        endpoint="predictions",
        method="GET",
        url="https://sra.dtn.com/v1/predictions",
        request_params={
            "path": "/predictions",
            "query": {"regionName": region_name, "predictionType": "risk-index"},
        },
        request_hash=f"hash-{run_id}",
        http_status=200,
        payload_text=text,
        payload_json=payload,
        payload_size_bytes=len(text.encode("utf-8")),
    )
    BronzeWriter(spark=spark, uc=uc, source="sra", run_id=run_id).ensure_table()
    BronzeWriter(spark=spark, uc=uc, source="sra", run_id=run_id).write([raw])


@pytest.mark.usefixtures("spark")
def test_flatten_hourly_array_and_pk_uniqueness(spark, test_catalog, fixture_path):
    uc = _uc(test_catalog)
    payload = json.loads((fixture_path / "sra_predictions.json").read_text())
    _land_predictions(spark, uc, "r1", payload, region_name="MIDWEST")

    rows_for_run = sra_predictions.upsert(spark, uc, run_id="r1")
    # 2 fips, varying hours: Hennepin has 2 hours, St. Louis has 1 = 3 rows
    assert rows_for_run == 3

    fq = uc.fq("silver", "sra_predictions")
    rows = spark.sql(
        f"SELECT fed_id, prediction_type, prediction_value, baseline_value, region_pulled "
        f"FROM {fq} ORDER BY fed_id, prediction_datetime"
    ).collect()
    assert [r["fed_id"] for r in rows] == ["27053", "27053", "27137"]
    assert all(r["prediction_type"] == "risk-index" for r in rows)
    assert rows[0]["prediction_value"] == 7.0
    assert rows[0]["baseline_value"] == 4.0
    assert all(r["region_pulled"] == "MIDWEST" for r in rows)

    # PK uniqueness: re-running the same payload should not duplicate rows
    sra_predictions.upsert(spark, uc, run_id="r1")
    total = spark.sql(f"SELECT count(*) AS c FROM {fq}").collect()[0]["c"]
    assert total == 3
