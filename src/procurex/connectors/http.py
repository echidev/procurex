from __future__ import annotations

import random
import re
import time
from collections.abc import Callable
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any

import requests

from procurex.connectors.base import ConnectorError, RateLimitError

DEFAULT_MAX_RETRIES = 3
DEFAULT_BACKOFF_SECONDS = 1.0
DEFAULT_TIMEOUT = (5.0, 30.0)
DEFAULT_MAX_RETRY_WAIT_SECONDS = 60.0

_SECRET_QUERY_PATTERN = re.compile(
    r"([?&][^=&]*?(?:key|token|secret|password|auth|credential)[^=&]*=)([^&#\s]+)",
    re.IGNORECASE,
)


def _redact_text(value: str) -> str:
    """Redact credential-like query parameters from arbitrary error text.

    Requests exceptions can embed the full prepared URL (including the query
    string) in their message.  SAM injects ``api_key`` as a query parameter, so
    raw exception text must never be surfaced to logs or callers.
    """
    return _SECRET_QUERY_PATTERN.sub(r"\1<redacted>", value)


def _parse_retry_after_at(value: str | None) -> datetime | None:
    """Parse Retry-After into a future UTC datetime.

    Returns None for missing, invalid, or past HTTP-date values.
    Delta-seconds are converted relative to current UTC time.
    """
    if value is None:
        return None
    stripped = value.strip()
    if not stripped:
        return None
    if stripped.isdigit():
        now = datetime.now(UTC)
        try:
            return datetime.fromtimestamp(now.timestamp() + float(stripped), UTC)
        except (OverflowError, OSError, ValueError):
            return None
    try:
        dt = parsedate_to_datetime(stripped)
    except (TypeError, ValueError, IndexError):
        return None
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    else:
        dt = dt.astimezone(UTC)
    if dt <= datetime.now(UTC):
        return None
    return dt


def _parse_retry_after(value: str | None) -> float | None:
    """Return seconds to wait, or None when Retry-After is not usable."""
    at = _parse_retry_after_at(value)
    if at is None:
        return None
    return max(0.0, at.timestamp() - datetime.now(UTC).timestamp())



def _response_error_detail(response: requests.Response, limit: int = 500) -> str:
    """Return a short, human-readable snippet of an error response body.

    Prefers common JSON error fields so validation failures (for example an HTTP
    400 from the USAspending search endpoints) surface actionable details instead
    of only the status code. The snippet is truncated. API error responses do not
    echo credentials, and this helper must not be used to inspect secret payloads.
    """
    try:
        payload = response.json()
    except ValueError:
        text = getattr(response, "text", "") or ""
        return _redact_text(text.strip()[:limit])
    if isinstance(payload, dict):
        for key in ("message", "detail", "error", "errors"):
            value = payload.get(key)
            if value:
                return _redact_text(str(value)[:limit])
    return _redact_text(str(payload)[:limit])


def request_with_retry(
    method: str,
    url: str,
    *,
    max_retries: int = DEFAULT_MAX_RETRIES,
    backoff_seconds: float = DEFAULT_BACKOFF_SECONDS,
    timeout: tuple[float, float] = DEFAULT_TIMEOUT,
    max_retry_wait_seconds: float = DEFAULT_MAX_RETRY_WAIT_SECONDS,
    retry_on_429: bool = True,
    before_attempt: Callable[[int, int], None] | None = None,
    **kwargs: Any,
) -> requests.Response:
    """Perform an HTTP request with bounded exponential back-off and jitter.

    Retries on timeouts/connection errors and 5xx responses. HTTP 429 is
    retried only when ``retry_on_429`` is True; SAM rate-limit handling uses
    terminal 429 handling instead.

    Args:
        method: HTTP method (``"GET"``, ``"POST"``, ...).
        url: Target URL.
        max_retries: Maximum number of retries. ``0`` means one attempt.
        backoff_seconds: Base delay for exponential back-off.
        timeout: (connect, read) timeout tuple passed to ``requests``.
        max_retry_wait_seconds: Upper bound for retry wait.
        retry_on_429: Whether 429 may be retried using Retry-After/backoff.
        before_attempt: Callback called before each attempt.

    Returns:
        A successful :class:`requests.Response`.

    Raises:
        RateLimitError: When HTTP 429 is returned and retry is disabled or exhausted.
        ConnectorError: When retries are exhausted or a non-retryable status is returned.
    """
    last_error: Exception | None = None
    last_status: int | None = None
    last_retry_after: str | None = None
    total_attempts = max_retries + 1

    for attempt in range(max_retries + 1):
        if before_attempt is not None:
            before_attempt(attempt + 1, total_attempts)
        try:
            response = requests.request(method, url, timeout=timeout, **kwargs)
        except (requests.ConnectionError, requests.Timeout) as exc:
            last_error = exc
            if attempt == max_retries:
                break
            delay = min(max_retry_wait_seconds, backoff_seconds * (2**attempt) + random.uniform(0, 0.5))
            time.sleep(delay)
            continue

        if response.status_code == 429:
            last_status = 429
            last_retry_after = response.headers.get("Retry-After")
            retry_after_at = _parse_retry_after_at(last_retry_after)
            if not retry_on_429:
                raise RateLimitError(
                    f"SAM rate limited after {attempt + 1} attempt(s) (last_status=429, retry_after={last_retry_after!r})",
                    status=429,
                    retry_after_raw=last_retry_after,
                    retry_after_at=retry_after_at,
                    attempts=attempt + 1,
                )
            if attempt == max_retries:
                raise RateLimitError(
                    f"Request to {url} rate limited after {attempt + 1} attempt(s) (last_status=429, retry_after={last_retry_after!r})",
                    status=429,
                    retry_after_raw=last_retry_after,
                    retry_after_at=retry_after_at,
                    attempts=attempt + 1,
                )
            retry_after = _parse_retry_after(last_retry_after)
            if retry_after is None:
                retry_after = backoff_seconds * (2**attempt) + random.uniform(0, 0.5)
            delay = min(max_retry_wait_seconds, retry_after)
            time.sleep(delay)
            continue

        # retry on 5xx
        if 500 <= response.status_code < 600:
            last_status = response.status_code
            last_retry_after = response.headers.get("Retry-After")
            if attempt == max_retries:
                break
            retry_after = _parse_retry_after(last_retry_after)
            if retry_after is None:
                retry_after = backoff_seconds * (2**attempt) + random.uniform(0, 0.5)
            delay = min(max_retry_wait_seconds, retry_after)
            time.sleep(delay)
            continue

        # any other non-2xx status is treated as an error
        if response.status_code >= 400:
            detail = _response_error_detail(response)
            suffix = f": {detail}" if detail else ""
            raise ConnectorError(f"HTTP {response.status_code} returned by {url}{suffix}")

        return response

    details: list[str] = [f"attempts={total_attempts}"]
    if last_status is not None:
        details.append(f"last_status={last_status}")
    if last_retry_after:
        details.append(f"retry_after={_redact_text(repr(last_retry_after))}")
    if last_error is not None:
        details.append(f"last_error={type(last_error).__name__}:{_redact_text(str(last_error))}")
    detail_str = ", ".join(details)
    raise ConnectorError(
        _redact_text(f"Request to {url} failed after {max_retries} retries ({detail_str})")
    ) from last_error
