"""SIA event-lifecycle MERGE: open → still-open → 3 misses → closed → reopen."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest

from sia_ingestion.bronze.writer import BronzeWriter
from sia_ingestion.config.models import MedallionSchemas, UnityCatalog
from sia_ingestion.http.base_client import RawResponse
from sia_ingestion.silver import sia_weather_events


def _uc(test_catalog) -> UnityCatalog:
    return UnityCatalog(
        catalog=test_catalog["catalog"],
        schemas=MedallionSchemas(
            bronze=test_catalog["bronze"],
            silver=test_catalog["silver"],
            gold=test_catalog["gold"],
        ),
    )


def _events_response(events: list[dict], run_id: str, hash_seed: str) -> RawResponse:
    payload = json.dumps(events)
    return RawResponse(
        endpoint="weather_events",
        method="GET",
        url="https://sia.dtn.com/v1/weather-events",
        request_params={"path": "/weather-events", "query": {"run": run_id}},
        request_hash=hash_seed,
        http_status=200,
        payload_text=payload,
        payload_json=events,
        payload_size_bytes=len(payload.encode("utf-8")),
    )


def _land(spark, uc, run_id: str, events: list[dict], hash_seed: str | None = None) -> None:
    writer = BronzeWriter(spark=spark, uc=uc, source="sia", run_id=run_id)
    writer.ensure_table()
    writer.write([_events_response(events, run_id, hash_seed or run_id)])


def _state(spark, uc) -> dict[str, dict]:
    rows = spark.sql(
        f"SELECT * FROM {uc.fq('silver', 'sia_weather_events')}"
    ).collect()
    return {r["weather_event_id"]: r.asDict() for r in rows}


@pytest.mark.usefixtures("spark")
def test_full_lifecycle_open_still_open_3_misses_closed_reopen(spark, test_catalog):
    uc = _uc(test_catalog)
    cap = 3  # close after 3 consecutive misses

    # --- Run 1: e1 + e2 first seen, both open
    _land(spark, uc, "r1", [{"id": "e1"}, {"id": "e2"}])
    sia_weather_events.upsert_lifecycle(spark, uc, run_id="r1", close_after_missed_polls=cap)
    s1 = _state(spark, uc)
    assert set(s1.keys()) == {"e1", "e2"}
    assert s1["e1"]["status"] == "open"
    assert s1["e1"]["consecutive_misses"] == 0
    assert s1["e1"]["first_seen_run_id"] == "r1"
    assert s1["e1"]["last_seen_run_id"] == "r1"
    assert s1["e1"]["closed_at"] is None

    # --- Run 2: e1 still present, e2 missing → e2 misses=1, both still open
    _land(spark, uc, "r2", [{"id": "e1"}])
    sia_weather_events.upsert_lifecycle(spark, uc, run_id="r2", close_after_missed_polls=cap)
    s2 = _state(spark, uc)
    assert s2["e1"]["status"] == "open" and s2["e1"]["consecutive_misses"] == 0
    assert s2["e1"]["last_seen_run_id"] == "r2"
    assert s2["e2"]["status"] == "open" and s2["e2"]["consecutive_misses"] == 1
    assert s2["e2"]["last_seen_run_id"] == "r1"

    # --- Run 3: e1 still present, e2 still missing → misses=2
    _land(spark, uc, "r3", [{"id": "e1"}])
    sia_weather_events.upsert_lifecycle(spark, uc, run_id="r3", close_after_missed_polls=cap)
    s3 = _state(spark, uc)
    assert s3["e2"]["status"] == "open" and s3["e2"]["consecutive_misses"] == 2

    # --- Run 4: e1 still present, e2 missing → misses=3 → CLOSED
    _land(spark, uc, "r4", [{"id": "e1"}])
    sia_weather_events.upsert_lifecycle(spark, uc, run_id="r4", close_after_missed_polls=cap)
    s4 = _state(spark, uc)
    assert s4["e2"]["status"] == "closed"
    assert s4["e2"]["closed_at"] is not None
    assert s4["e2"]["consecutive_misses"] == 3

    # --- Run 5: e2 reappears → REOPEN with closed_at cleared, misses reset
    _land(spark, uc, "r5", [{"id": "e1"}, {"id": "e2"}])
    sia_weather_events.upsert_lifecycle(spark, uc, run_id="r5", close_after_missed_polls=cap)
    s5 = _state(spark, uc)
    assert s5["e2"]["status"] == "open"
    assert s5["e2"]["consecutive_misses"] == 0
    assert s5["e2"]["closed_at"] is None
    assert s5["e2"]["last_seen_run_id"] == "r5"


@pytest.mark.usefixtures("spark")
def test_alt_event_id_field_names_work(spark, test_catalog):
    """Lifecycle accepts weather_event_id, weatherEventId, eventId, and id."""
    uc = _uc(test_catalog)
    events = [
        {"weatherEventId": "alpha"},
        {"weather_event_id": "beta"},
        {"eventId": "gamma"},
        {"event_id": "delta"},
        {"id": "epsilon"},
    ]
    _land(spark, uc, "r1", events)
    sia_weather_events.upsert_lifecycle(spark, uc, run_id="r1", close_after_missed_polls=3)
    s = _state(spark, uc)
    assert set(s.keys()) == {"alpha", "beta", "gamma", "delta", "epsilon"}


@pytest.mark.usefixtures("spark")
def test_latest_payload_refreshes_each_poll(spark, test_catalog):
    uc = _uc(test_catalog)
    _land(spark, uc, "r1", [{"id": "e1", "intensity": "low"}])
    sia_weather_events.upsert_lifecycle(spark, uc, run_id="r1", close_after_missed_polls=3)
    s1 = _state(spark, uc)
    assert "low" in s1["e1"]["latest_payload"]

    _land(spark, uc, "r2", [{"id": "e1", "intensity": "extreme"}])
    sia_weather_events.upsert_lifecycle(spark, uc, run_id="r2", close_after_missed_polls=3)
    s2 = _state(spark, uc)
    assert "extreme" in s2["e1"]["latest_payload"]
    assert "low" not in s2["e1"]["latest_payload"]


@pytest.mark.usefixtures("spark")
def test_close_threshold_configurable(spark, test_catalog):
    """Setting cap=1 closes events after a single miss."""
    uc = _uc(test_catalog)
    _land(spark, uc, "r1", [{"id": "e1"}])
    sia_weather_events.upsert_lifecycle(spark, uc, run_id="r1", close_after_missed_polls=1)
    _land(spark, uc, "r2", [])  # empty events response: e1 missing
    sia_weather_events.upsert_lifecycle(spark, uc, run_id="r2", close_after_missed_polls=1)
    s = _state(spark, uc)
    assert s["e1"]["status"] == "closed"
    assert s["e1"]["consecutive_misses"] == 1


# Suppress unused-import lint noise from datetime helpers (used in future ext)
_ = (datetime, timedelta, UTC)
