"""ISO 8601 helpers and run_id minting."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from ulid import ULID


def utc_now() -> datetime:
    return datetime.now(tz=UTC)


def to_iso_z(dt: datetime) -> str:
    """Render a UTC datetime as an ISO 8601 string ending in Z (no microseconds)."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def parse_iso_z(s: str) -> datetime:
    """Parse an ISO 8601 string (Z or offset) into a UTC datetime."""
    cleaned = s.replace("Z", "+00:00")
    dt = datetime.fromisoformat(cleaned)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def forecast_window(horizon_days: int, now: datetime | None = None) -> tuple[datetime, datetime]:
    """Return (start, end) for a 'next horizon_days' forecast window in UTC."""
    start = (now or utc_now()).replace(microsecond=0)
    end = start + timedelta(days=horizon_days)
    return start, end


def new_run_id() -> str:
    return str(ULID())
