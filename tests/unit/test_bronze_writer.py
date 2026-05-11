"""End-to-end test of BronzeWriter idempotency on a local Delta+Spark session."""

from __future__ import annotations

import json

import pytest

from sia_ingestion.bronze.writer import BronzeWriter
from sia_ingestion.config.models import MedallionSchemas, UnityCatalog
from sia_ingestion.http.base_client import RawResponse


def _make_uc(test_catalog) -> UnityCatalog:
    return UnityCatalog(
        catalog=test_catalog["catalog"],
        schemas=MedallionSchemas(
            bronze=test_catalog["bronze"],
            silver=test_catalog["silver"],
            gold=test_catalog["gold"],
        ),
    )


def _make_response(endpoint: str, hash_seed: str, payload: object) -> RawResponse:
    text = json.dumps(payload)
    return RawResponse(
        endpoint=endpoint,
        method="GET",
        url=f"https://example/{endpoint}?seed={hash_seed}",
        request_params={"path": f"/{endpoint}", "query": {"seed": hash_seed}},
        request_hash=hash_seed,
        http_status=200,
        payload_text=text,
        payload_json=payload,
        payload_size_bytes=len(text.encode("utf-8")),
    )


@pytest.mark.usefixtures("spark")
def test_bronze_merge_dedups_within_run(spark, test_catalog):
    uc = _make_uc(test_catalog)
    writer = BronzeWriter(spark=spark, uc=uc, source="sra", run_id="run-A")
    writer.ensure_table()

    raws = [
        _make_response("regions", "h1", ["CONUS", "MIDWEST"]),
        _make_response("predictions", "h2", [{"x": 1}]),
    ]

    # First land — both rows insert
    inserted_first = writer.write(raws)
    assert inserted_first == 2

    # Re-run with the same payloads (same run_id + endpoint + request_hash) — no-op
    inserted_second = writer.write(raws)
    assert inserted_second == 0

    fq = uc.fq("bronze", "sra_raw")
    total = spark.sql(f"SELECT count(*) AS c FROM {fq}").collect()[0]["c"]
    assert total == 2


@pytest.mark.usefixtures("spark")
def test_bronze_different_run_ids_coexist(spark, test_catalog):
    uc = _make_uc(test_catalog)
    raws = [_make_response("regions", "h1", ["CONUS"])]

    BronzeWriter(spark=spark, uc=uc, source="sra", run_id="run-A").ensure_table()
    a = BronzeWriter(spark=spark, uc=uc, source="sra", run_id="run-A")
    b = BronzeWriter(spark=spark, uc=uc, source="sra", run_id="run-B")
    a.write(raws)
    b.write(raws)

    fq = uc.fq("bronze", "sra_raw")
    total = spark.sql(f"SELECT count(*) AS c FROM {fq}").collect()[0]["c"]
    assert total == 2


@pytest.mark.usefixtures("spark")
def test_bronze_partition_columns_present(spark, test_catalog):
    uc = _make_uc(test_catalog)
    writer = BronzeWriter(spark=spark, uc=uc, source="sia", run_id="run-X")
    writer.ensure_table()
    writer.write([_make_response("weather_events", "h1", [])])
    fq = uc.fq("bronze", "sia_raw")
    cols = {r["col_name"] for r in spark.sql(f"DESCRIBE {fq}").collect()}
    for required in ("run_id", "endpoint", "request_hash", "ingest_date", "payload"):
        assert required in cols
