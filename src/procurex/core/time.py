from __future__ import annotations

from datetime import UTC, datetime

from procurex.core._util import parse_iso_date, utc_today

__all__ = ["parse_iso_date", "utc_today", "utc_now_iso"]


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(UTC).isoformat()
