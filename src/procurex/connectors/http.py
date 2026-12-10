from __future__ import annotations

import random
import time
from typing import Any

import requests

from procurex.connectors.base import ConnectorError

DEFAULT_MAX_RETRIES = 3
DEFAULT_BACKOFF_SECONDS = 1.0
DEFAULT_TIMEOUT = (5.0, 30.0)


def request_with_retry(
    method: str,
    url: str,
    *,
    max_retries: int = DEFAULT_MAX_RETRIES,
    backoff_seconds: float = DEFAULT_BACKOFF_SECONDS,
    timeout: tuple[float, float] = DEFAULT_TIMEOUT,
    **kwargs: Any,
) -> requests.Response:
    """Perform an HTTP request with bounded exponential back‑off and jitter.

    Retries on:

    * :class:`requests.Timeout` or :class:`requests.ConnectionError`
    * HTTP ``5xx`` responses
    * HTTP ``429`` responses (honours ``Retry-After`` when present)

    Any other ``4xx`` response is raised immediately as
    :class:`~procurex.connectors.base.ConnectorError`.

    Args:
        method: HTTP method (``"GET"``, ``"POST"``, …).
        url: Target URL.
        max_retries: Maximum number of retries (default 3).  A value of ``0``
            means a single attempt with no retries.
        backoff_seconds: Base delay in seconds for exponential back‑off.
        timeout: ``(connect, read)`` timeout tuple passed to ``requests``.
        **kwargs: Additional keyword arguments forwarded to
            ``requests.request`` (e.g. ``params`` or ``json``).

    Returns:
        A :class:`requests.Response` with a successful status code.

    Raises:
        ConnectorError: If all retries are exhausted or a non‑retryable
            ``4xx``/``5xx`` status is received.
    """
    last_error: Exception | None = None
    for attempt in range(max_retries + 1):
        try:
            response = requests.request(method, url, timeout=timeout, **kwargs)
        except (requests.ConnectionError, requests.Timeout) as exc:
            last_error = exc
            if attempt == max_retries:
                break
            # exponential back‑off + a small random jitter
            time.sleep(backoff_seconds * (2**attempt) + random.uniform(0, 0.5))
            continue

        # retry on 429 or 5xx
        if response.status_code == 429 or 500 <= response.status_code < 600:
            if attempt == max_retries:
                break
            retry_after = response.headers.get("Retry-After")
            if retry_after is not None and retry_after.strip().isdigit():
                delay = float(retry_after)
            else:
                delay = backoff_seconds * (2**attempt) + random.uniform(0, 0.5)
            time.sleep(delay)
            continue

        # any other non‑2xx status is treated as an error
        if response.status_code >= 400:
            raise ConnectorError(f"HTTP {response.status_code} returned by {url}")

        return response

    raise ConnectorError(
        f"Request to {url} failed after {max_retries} retries"
    ) from last_error
