from __future__ import annotations

from datetime import UTC, date, datetime
from typing import Any

from requests import Response

from procurex.connectors.base import ConnectorError


def utc_today() -> date:
    """Return today's date in UTC.

    All date-only windows (``window_start`` / ``window_end``) and the
    ``ingest_date`` partition are interpreted in UTC. A run at 23:30 WIB
    (UTC+7) falls on the previous UTC date, so operators should use the UTC
    date when comparing against UTC-partitioned runs.

    Returns:
        The current UTC date as a :class:`datetime.date`.
    """
    return datetime.now(UTC).date()


def parse_iso_date(value: str) -> date:
    """Parse an ISO‑format string (``YYYY‑MM‑DD``) into a ``date``.

    Args:
        value: An ISO‑format date string.

    Returns:
        The parsed :class:`datetime.date`.

    Raises:
        ConnectorError: If ``value`` is not a valid ISO date.
    """
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise ConnectorError(f"Invalid ISO‑date: {value}") from exc


def decode_json_object(response: Response, source: str) -> dict[str, Any]:
    """Decode a JSON response from an HTTP request and return a dict.

    Args:
        response: The :class:`requests.Response` to decode.
        source: Human‑readable source name used in error messages.

    Returns:
        The decoded JSON object as a dict.

    Raises:
        ConnectorError: If the response body is not valid JSON or is not a
            JSON object.
    """
    try:
        payload = response.json()
    except ValueError as exc:
        raise ConnectorError(f"{source} returned malformed JSON") from exc
    if not isinstance(payload, dict):
        raise ConnectorError(f"{source} returned a non‑object JSON payload")
    return payload
