from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any


class ConnectorError(Exception):
    """Raised when a connector cannot complete an operation."""


class RateLimitError(ConnectorError):
    """Raised when upstream returns HTTP 429 Too Many Requests.

    Attributes:
        status: HTTP status code, normally 429.
        retry_after_raw: Raw ``Retry-After`` header value, if present.
        retry_after_at: Parsed future retry time (timezone-aware UTC), if valid.
        attempts: Number of HTTP attempts made before giving up.
    """

    def __init__(
        self,
        message: str,
        *,
        status: int = 429,
        retry_after_raw: str | None = None,
        retry_after_at: Any | None = None,
        attempts: int = 1,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.retry_after_raw = retry_after_raw
        self.retry_after_at = retry_after_at
        self.attempts = attempts


@dataclass(frozen=True)
class RawPage:
    """A raw page returned by an extractor, together with metadata.

    Attributes:
        entity: Source entity name (e.g. ``opportunities``, ``transactions``).
        page_index: Zero‑based (or one‑based) page number in the extraction run.
        request_context: Parameters that were sent to the API (secrets redacted).
        payload: The full JSON response payload.
        record_count: Number of records contained in this page.
    """

    entity: str
    page_index: int
    request_context: dict[str, Any]
    payload: dict[str, Any]
    record_count: int = 0
    raw_bytes: bytes | None = None
    parse_error: str | None = None


@dataclass(frozen=True)
class RuntimeOptions:
    """Immutable runtime tuning options for a connector, supplied at construction time.

    Each field may be ``None``; when ``None`` the connector falls back to the
    values read from ``config.yaml`` and then to the hard‑coded defaults that the
    connector already uses.
    """
    request_delay: float | None = None
    max_requests_per_run: int | None = None
    daily_request_budget: int | None = None
    max_retry_wait_seconds: float | None = None
    circuit_breaker_5xx_limit: int | None = None
    circuit_breaker_cooldown_seconds: float | None = None
    max_pages: int | None = None
    max_window_days: int | None = None
    incremental_overlap_days: int | None = None


class BaseConnector(ABC):
    """Shared interface for source‑API connectors.

    All concrete connectors (``SamConnector``, ``UsaSpendingConnector``) must
    implement the seven abstract methods defined below.  The interface is
    designed so that the orchestration layer ``run_extract`` can work with any
    connector without knowing the underlying HTTP details.

    Attributes:
        source_name: Human‑readable name of the data source (used for logging
            and checkpoint paths).
        entity_name: Name of the entity type handled by this connector
            (e.g. ``opportunities``, ``transactions``).
        default_page_size: Page size to use when none is supplied by the caller.
    """

    source_name: str
    entity_name: str
    default_page_size: int = 100

    @abstractmethod
    def health_check(self) -> dict[str, Any]:
        """Return a tiny status dict that proves the source API is reachable.

        The returned dict should contain at least a ``status`` key.  No
        credentials are sent in this call; it is intended as a quick liveness
        probe for CI / health‑checks.

        Returns:
            A minimal dict, e.g. ``{"status": "ok", "totalRecords": 42}``.
        """

    @abstractmethod
    def fetch_page(self, request_context: Mapping[str, Any]) -> dict[str, Any]:
        """Fetch exactly one raw page from the source API.

        The ``request_context`` mapping must contain all parameters needed to
        form the request (e.g. ``api_key``, ``page``, ``offset``, date windows).
        **The ``api_key`` value must not be present in ``request_context`` or, if
        present, it must be redacted before any logging.**

        Args:
            request_context: Mapping of request parameters.

        Returns:
            A dict representing the raw API response (normally the parsed JSON
            payload).
        """

    @abstractmethod
    def persist_raw(
        self, response: Mapping[str, Any], metadata: Mapping[str, Any]
    ) -> str:
        """Persist one raw response to storage and return its URI.

        The ``metadata`` mapping should include at least ``run_id``,
        ``ingest_date``, ``entity`` and ``page`` so that the stored object can be
        traced back to a specific extraction run.

        Args:
            response: The raw API response dict.
            metadata: Metadata describing where / how to store the response.

        Returns:
            An URI (e.g. ``s3://bucket/key``) identifying the stored object.
        """

    @abstractmethod
    def write_checkpoint(self, state: Mapping[str, Any]) -> None:
        """Persist the connector checkpoint so a later run can resume.

        The ``state`` mapping must contain enough information to resume the
        extraction from the same point (typically ``last_offset`` / ``last_page``,
        ``watermark``, ``run_id``, and a hash of the API key – never the key
        itself).

        Args:
            state: Checkpoint state dict.
        """

    @abstractmethod
    def emit_run_metrics(self, metrics: Mapping[str, Any]) -> None:
        """Emit a small dict with run‑time metrics for observability.

        The ``metrics`` dict should contain at least the following keys:
        ``run_id``, ``source``, ``entity``, ``status``, ``started_at``,
        ``finished_at``, ``pages_requested``, ``pages_succeeded``,
        ``records_received``, ``bytes_written``, ``runtime_ms``.

        Args:
            metrics: Metrics dict produced by a single extraction run.
        """

    @abstractmethod
    def extract_initial(
        self,
        *,
        window_start: str,
        window_end: str,
        filters: Mapping[str, Any],
        page_size: int,
        checkpoint: Mapping[str, Any] | None = None,
        max_pages: int | None = None,
        on_page: Callable[[RawPage, Mapping[str, Any]], None] | None = None,
    ) -> tuple[list[RawPage], dict[str, Any]]:
        """Extract data for the initial window (full date range).

        Args:
            window_start: ISO‑format start date (``YYYY‑MM‑DD``).
            window_end: ISO‑format end date (``YYYY‑MM‑DD``).
            filters: Additional free‑form filters supplied by the caller.
            page_size: Number of records per API page.
            checkpoint: Optional checkpoint from a previous run (may be ``None``).
            max_pages: Hard limit on the number of pages to fetch; ``None`` means
                use the connector default.

        Returns:
            A ``tuple`` of ``(pages, final_checkpoint)`` where ``pages`` is a list
            of :class:`RawPage` objects and ``final_checkpoint`` is a dict suitable
            for passing to ``write_checkpoint``.
        """

    @abstractmethod
    def extract_incremental(
        self,
        *,
        watermark: str,
        filters: Mapping[str, Any],
        page_size: int,
        checkpoint: Mapping[str, Any] | None = None,
        max_pages: int | None = None,
        on_page: Callable[[RawPage, Mapping[str, Any]], None] | None = None,
    ) -> tuple[list[RawPage], dict[str, Any]]:
        """Extract data incrementally using a watermark / overlap window.

        Args:
            watermark: The date / watermark from the previous run (ISO format).
            filters: Additional free‑form filters.
            page_size: Number of records per API page.
            checkpoint: Optional checkpoint from a previous run (may be ``None``).
            max_pages: Hard limit on the number of pages to fetch; ``None`` means
                use the connector default.

        Returns:
            A ``tuple`` of ``(pages, final_checkpoint)`` as for
            ``extract_initial``.
        """
