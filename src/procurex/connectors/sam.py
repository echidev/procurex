"""SAM.gov Opportunities API v2 connector.

This module implements the :class:`~procurex.connectors.base.BaseConnector` interface
for the SAM.gov Opportunities public API, following the design described in
``docs/TDD.md`` §4.2.

The connector is deliberately thin: it deals only with HTTP, pagination, and
raw-page persistence.  All orchestration (run-ID generation, checkpoint writing,
metrics emission) lives in :mod:`procurex.pipelines.ingest`.
"""

from __future__ import annotations

import logging
import time
import uuid
from collections.abc import Callable, Mapping
from datetime import date, timedelta
from typing import Any

from procurex.config.loader import get_config
from procurex.connectors.base import BaseConnector, ConnectorError, RateLimitError, RawPage, RuntimeOptions
from procurex.connectors.http import request_with_retry
from procurex.core._util import decode_json_object, parse_iso_date, utc_today
from procurex.storage import request_budget
from procurex.storage import s3 as s3_helper

logger = logging.getLogger(__name__)

BASE_URL = "https://api.sam.gov/opportunities/v2/search"
SOURCE_NAME = "sam_gov"
ENTITY_NAME = "opportunities"
DEFAULT_PAGE_SIZE = 1000
DEFAULT_MAX_PAGES = 50
DEFAULT_INCREMENTAL_OVERLAP_DAYS = 1
TIMEOUT = (5.0, 30.0)


def _format_sam_date(value: date) -> str:
    """Convert a ``date`` to SAM's ``MM/DD/YYYY`` string.

    Args:
        value: A ``date`` instance.

    Returns:
        A string in the form ``MM/DD/YYYY``.
    """
    return value.strftime("%m/%d/%Y")


def _build_sam_params(
    *,
    posted_from: date,
    posted_to: date,
    ncode: str | None = None,
    limit: int = DEFAULT_PAGE_SIZE,
    offset: int = 0,
) -> dict[str, str]:
    """Build the query-parameter dict for a SAM Opportunities request.

    The returned dict does **not** include the API key; the key is injected
    later by :meth:`SamConnector.fetch_page` so that it never ends up in
    request-context logs or checkpoints.

    Args:
        posted_from: Start of the posting date window.
        posted_to: End of the posting date window.
        ncode: Optional NAICS code filter.
        limit: Page size (maximum 1000 for the SAM Opportunities API).
        offset: Page offset (0-based).

    Returns:
        A ``dict`` suitable for passing to ``requests.get(..., params=...)``.
    """
    params: dict[str, str] = {
        "postedFrom": _format_sam_date(posted_from),
        "postedTo": _format_sam_date(posted_to),
        "limit": str(limit),
        "offset": str(offset),
    }
    if ncode is not None:
        params["ncode"] = str(ncode)
    return params


def _validate_window(window_start: str, window_end: str, *, max_days: int) -> tuple[date, date]:
    """Validate an inclusive posting-date window against the SAM one-year limit.

    SAM.gov counts the ``postedFrom``/``postedTo`` span inclusively and rejects
    ranges spanning more than one year, so the check uses
    ``(end - start).days + 1`` rather than the raw difference.
    """
    start = parse_iso_date(window_start)
    end = parse_iso_date(window_end)
    if start > end:
        raise ConnectorError("window_start must be <= window_end")
    inclusive_days = (end - start).days + 1
    if inclusive_days > max_days:
        raise ConnectorError(f"SAM date window exceeds {max_days} days")
    return start, end


class SamConnector(BaseConnector):
    """Connector for the SAM.gov Opportunities API v2.

    The real SAM.gov API key is provided at instantiation time and is **never**
    hard-coded in source files.  The caller is responsible for injecting a valid
    key (e.g. from ``~/.config/procurex/secrets.env``) and for keeping it out of
    logs and version control.

    Pagination, checkpointing, and retry semantics follow ``docs/TDD.md`` §4.2
    and §10.

    Attributes:
        source_name: ``"sam_gov"``.
        entity_name: ``"opportunities"``.
        default_page_size: Default page size (1000), the maximum allowed by the
            SAM Opportunities API.
    """

    source_name = SOURCE_NAME
    entity_name = ENTITY_NAME
    default_page_size = DEFAULT_PAGE_SIZE

    def __init__(self, api_key: str, runtime: RuntimeOptions | None = None) -> None:
        """Initialise the SAM connector.

        Args:
            api_key: A valid SAM.gov public API key.  Must not be empty.
            runtime: Optional runtime tuning options.  When ``None`` the connector
                falls back to the values in ``config.yaml``.

        Raises:
            ConnectorError: If ``api_key`` is ``None`` or an empty string.
        """
        if not api_key or not api_key.strip():
            raise ConnectorError("SAM.gov API key is required")
        self._api_key = api_key
        self._runtime = runtime or RuntimeOptions()

    def _base_url(self) -> str:
        return get_config().get_sam_base_url()

    def _headers(self) -> dict[str, str]:
        return {"User-Agent": get_config().get_sam_user_agent(), "Accept": "application/json"}

    def health_check(self) -> dict[str, Any]:
        """Check that the SAM.gov Opportunities API is reachable.

        Sends a minimal request (one page, ``limit=1``) for the day prior to
        today.  The response is validated for a successful HTTP status and a
        parseable JSON payload containing ``totalRecords``.

        Returns:
            A dict with at least ``{"status": "ok", "totalRecords": <int>}``.

        Raises:
            ConnectorError: If the HTTP request fails or the JSON payload is
                malformed / missing ``totalRecords``.
        """
        config = get_config()
        today = utc_today()
        yesterday = today - timedelta(days=1)
        params = _build_sam_params(
            posted_from=yesterday,
            posted_to=today,
            limit=1,
            offset=0,
        )
        params["api_key"] = self._api_key
        response = request_with_retry(
            "GET",
            self._base_url(),
            params=params,
            headers=self._headers(),
            timeout=TIMEOUT,
            max_retry_wait_seconds=config.get_sam_max_retry_wait_seconds(),
        )
        payload = decode_json_object(response, "SAM.gov")
        return {"status": "ok", "totalRecords": int(payload.get("totalRecords", 0))}

    def _fetch_page_response(
        self,
        request_context: Mapping[str, Any],
        *,
        before_attempt: Callable[[int, int], None] | None = None,
        max_retry_wait_seconds: float | None = None,
    ) -> dict[str, Any]:
        """Fetch a SAM.gov page and return raw bytes, payload, and parse status."""
        params = dict(request_context["params"])
        params["api_key"] = self._api_key
        config = get_config()
        retry_wait = (
            float(max_retry_wait_seconds)
            if max_retry_wait_seconds is not None
            else config.get_sam_max_retry_wait_seconds()
        )
        response = request_with_retry(
            "GET",
            self._base_url(),
            params=params,
            headers=self._headers(),
            timeout=TIMEOUT,
            max_retry_wait_seconds=retry_wait,
            before_attempt=before_attempt,
        )
        raw_bytes = getattr(response, "content", None)
        if not isinstance(raw_bytes, bytes):
            raw_bytes = b""
        status_code = int(getattr(response, "status_code", 0) or 0)
        try:
            payload = decode_json_object(response, "SAM.gov")
            parse_error = None
        except ConnectorError:
            logger.error(
                "SAM.gov returned malformed JSON (status=%s bytes=%s)",
                status_code,
                len(raw_bytes),
            )
            payload = {}
            parse_error = "malformed_json"
        return {"payload": payload, "raw_bytes": raw_bytes, "status_code": status_code, "parse_error": parse_error}

    def fetch_page(self, request_context: Mapping[str, Any]) -> dict[str, Any]:
        """Fetch one page of SAM.gov Opportunities results.

        The ``request_context`` mapping must contain a ``params`` key whose value
        is the query-parameter dict.  The API key is injected only at request time
        and must not be logged or persisted.
        """
        return self._fetch_page_response(request_context)["payload"]

    def persist_raw(
        self, response: Mapping[str, Any], metadata: Mapping[str, Any]
    ) -> str:
        """Persist one raw SAM.gov page response to S3.

        The S3 key follows the layout prescribed by ``docs/TDD.md`` §5:

        ``raw/source=sam_gov/entity=opportunities/ingest_date=YYYY‑MM‑DD/
         run_id=<uuid>/page=<offset>.json``

        Args:
            response: The raw API response dict.
            metadata: Must contain ``run_id`` (str), ``ingest_date`` (str
                ``YYYY‑MM‑DD``), ``entity`` (str) and ``page`` (int).

        Returns:
            The S3 URI of the uploaded object.

        Raises:
            ConnectorError: If the bucket name is not configured or the upload
                fails.
        """
        run_id = str(metadata["run_id"])
        ingest_date = str(metadata["ingest_date"])
        page = int(metadata["page"])
        key = (
            f"raw/source={self.source_name}/entity={self.entity_name}/"
            f"ingest_date={ingest_date}/run_id={run_id}/page={page}.json"
        )
        try:
            return s3_helper.upload_json(key, response)
        except s3_helper.S3ConfigurationError:
            raise
        except Exception as exc:  # pragma: no cover
            raise ConnectorError(f"Failed to upload S3 object {key}") from exc

    def write_checkpoint(self, state: Mapping[str, Any]) -> None:
        """Persist the SAM connector checkpoint to S3.

        The checkpoint file is stored under

        ``checkpoints/source=sam_gov/entity=opportunities.json``

        The state dict should contain at minimum ``last_offset``, ``watermark``,
        ``records_seen``, ``run_id`` and (optionally) ``api_key_hash``.  Any
        field whose name contains ``key`` or ``secret`` is stripped before the
        checkpoint is written, ensuring the raw API key is never persisted.

        Args:
            state: Checkpoint state dict.

        Raises:
            ConnectorError: If the bucket name is missing or the upload fails.
        """
        key = f"checkpoints/source={self.source_name}/entity={self.entity_name}.json"
        clean_state = {
            k: v
            for k, v in state.items()
            if "key" not in k.lower() and "secret" not in k.lower()
        }
        try:
            s3_helper.upload_json(key, clean_state)
        except s3_helper.S3ConfigurationError:
            raise
        except Exception as exc:  # pragma: no cover
            raise ConnectorError(f"Failed to write checkpoint S3 object {key}") from exc

    def emit_run_metrics(self, metrics: Mapping[str, Any]) -> None:
        """Emit run metrics for the SAM extraction.

        The metrics dict is logged at ``INFO`` level.  Any field whose name
        contains ``key`` or ``secret`` is redacted before logging to avoid
        accidental credential leakage.

        Args:
            metrics: Metrics dict produced by a single extraction run.
        """
        safe: dict[str, Any] = {}
        for key, value in dict(metrics).items():
            if "key" in key.lower() or "secret" in key.lower():
                safe[key] = "<redacted>"
            else:
                safe[key] = value
        logger.info("sam run metrics: %s", safe)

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
            window_start: ISO-format start date (``YYYY-MM-DD``).
            window_end: ISO-format end date (``YYYY-MM-DD``).
            filters: Additional free-form filters supplied by the caller.
            page_size: Number of records per API page.
            checkpoint: Optional checkpoint from a previous run (may be ``None``).
            max_pages: Hard limit on the number of pages to fetch; ``None`` means
                use the connector default.
            on_page: Optional callback invoked after every successfully fetched
                page with the raw page and interim checkpoint state. The caller
                must persist raw bytes before this callback returns; the connector
                stops fetching further pages if the callback raises.

        Returns:
            A ``tuple`` of ``(pages, final_checkpoint)`` where ``pages`` is a list
            of :class:`RawPage` objects and ``final_checkpoint`` is a dict suitable
            for passing to ``write_checkpoint``.
        """
        config = get_config()
        effective_filters = dict(filters or {})
        effective_page_size = page_size if page_size is not None else config.get_sam_page_size()
        effective_max_pages = max_pages if max_pages is not None else config.get_sam_max_pages()
        max_requests_cfg = int(
            self._runtime.max_requests_per_run
            if self._runtime.max_requests_per_run is not None
            else config.get_sam_max_requests_per_run()
        )
        max_requests = min(effective_max_pages, max_requests_cfg)

        if effective_page_size <= 0 or effective_page_size > 1000:
            raise ConnectorError("SAM page_size must be between 1 and 1000")

        ws, we = _validate_window(window_start, window_end, max_days=config.get_sam_max_window_days())
        ncode = effective_filters.get("ncode")
        if ncode is None:
            ncode = config.get_sam_naics()
            if ncode is not None:
                effective_filters["ncode"] = ncode

        offset = 0
        if checkpoint:
            # Resume only when checkpoint matches same window/filter intent.
            same_window = (
                str(checkpoint.get("window_start")) == window_start
                and str(checkpoint.get("window_end")) == window_end
            )
            same_ncode = str(checkpoint.get("ncode")) == str(ncode) if ncode is not None else checkpoint.get("ncode") in (None, "")
            same_mode = str(checkpoint.get("mode", "initial")) == "initial"
            if same_window and same_ncode and same_mode:
                try:
                    offset = int(checkpoint.get("next_offset", checkpoint.get("last_offset", 0)))
                except (TypeError, ValueError):
                    offset = 0

        pages: list[RawPage] = []
        records_seen = 0
        total_records_from_api = 0
        budget_date = utc_today().isoformat()
        budget_run_id = str((checkpoint or {}).get("run_id") or uuid.uuid4().hex)
        budget = int(
            self._runtime.daily_request_budget
            if self._runtime.daily_request_budget is not None
            else config.get_sam_daily_request_budget()
        )
        request_delay = (
            float(self._runtime.request_delay)
            if self._runtime.request_delay is not None
            else config.get_sam_request_delay_seconds()
        )
        max_retry_wait = (
            float(self._runtime.max_retry_wait_seconds)
            if self._runtime.max_retry_wait_seconds is not None
            else config.get_sam_max_retry_wait_seconds()
        )
        attempts_used = 0
        stop_reason: str | None = None

        def _before_attempt(attempt: int, total: int) -> None:
            nonlocal attempts_used, stop_reason
            if request_delay > 0:
                time.sleep(request_delay)
            try:
                request_budget.reserve_attempt(
                    source=SOURCE_NAME,
                    entity=ENTITY_NAME,
                    date_utc=budget_date,
                    budget=budget,
                    run_id=budget_run_id,
                )
                attempts_used += 1
            except RuntimeError:
                stop_reason = "quota_budget_reached"
                raise

        for _ in range(max_requests):
            if stop_reason:
                break
            params = _build_sam_params(
                posted_from=ws,
                posted_to=we,
                ncode=str(ncode) if ncode is not None else None,
                limit=effective_page_size,
                offset=offset,
            )
            request_context = {"params": dict(params)}  # no api_key
            try:
                page_response = self._fetch_page_response(
                    request_context,
                    before_attempt=_before_attempt,
                    max_retry_wait_seconds=max_retry_wait,
                )
            except RateLimitError as exc:
                stop_reason = "rate_limited"
                request_budget.mark_rate_limited(
                    source=SOURCE_NAME,
                    entity=ENTITY_NAME,
                    date_utc=budget_date,
                    budget=budget,
                    run_id=budget_run_id,
                    cooldown_until=exc.retry_after_at,
                    max_cooldown_seconds=config.get_sam_max_rate_limit_cooldown_seconds(),
                )
                break
            except RuntimeError:
                break

            payload = dict(page_response.get("payload") or {})
            raw_bytes = page_response.get("raw_bytes")
            if not isinstance(raw_bytes, bytes) or not raw_bytes:
                raw_bytes = b""
            parse_error = page_response.get("parse_error")
            if parse_error:
                logger.error("SAM.gov returned malformed JSON (offset=%s bytes=%s)", offset, len(raw_bytes))

            total_records_from_api = int(payload.get("totalRecords", 0)) if not parse_error else 0
            data = payload.get("opportunitiesData", payload.get("data", []))
            record_count = len(data) if isinstance(data, list) and not parse_error else 0

            page = RawPage(
                entity=self.entity_name,
                page_index=offset,
                request_context=request_context,
                payload=payload,
                record_count=record_count,
                raw_bytes=raw_bytes or None,
                parse_error=parse_error,
            )
            pages.append(page)
            records_seen += record_count
            offset += effective_page_size

            if on_page is not None:
                page_state: dict[str, Any] = {
                    "last_offset": offset,
                    "next_offset": offset,
                    "records_seen": records_seen,
                    "window_start": window_start,
                    "window_end": window_end,
                    "ncode": str(ncode) if ncode is not None else None,
                    "attempts_used": attempts_used,
                    "budget_date": budget_date,
                    "stop_reason": stop_reason,
                    "total_records": total_records_from_api,
                    "status": "running",
                }
                on_page(page, page_state)

            if parse_error:
                stop_reason = parse_error
                break
            if total_records_from_api <= 0:
                stop_reason = "no_more_records"
                break
            if records_seen >= total_records_from_api:
                break
            if record_count <= 0:
                stop_reason = "empty_page"
                break

        # Detect truncation: stopped by cap (max_requests) while API had more records.
        if stop_reason in (None, "") and pages and total_records_from_api > 0 and records_seen < total_records_from_api:
            stop_reason = "max_pages_reached"

        final_checkpoint = {
            "last_offset": offset,
            "next_offset": offset,
            "records_seen": records_seen,
            "window_start": window_start,
            "window_end": window_end,
            "ncode": str(ncode) if ncode is not None else None,
            "attempts_used": attempts_used,
            "budget_date": budget_date,
            "stop_reason": stop_reason,
            "total_records": total_records_from_api,
        }
        if stop_reason == "quota_budget_reached":
            final_checkpoint["status"] = "quota_limited"
        if stop_reason == "rate_limited":
            final_checkpoint["status"] = "rate_limited"
        if stop_reason == "max_pages_reached":
            final_checkpoint["status"] = "truncated"
        return pages, final_checkpoint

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

        This uses posted-date windowing because SAM Opportunities API has no
        documented lastModified filter. The window is
        ``[watermark - overlap_days, today]`` and must still satisfy SAM's
        one-year max range.

        Args:
            watermark: ISO-format date from previous run.
            filters: Additional free-form filters.
            page_size: Number of records per API page.
            checkpoint: Optional checkpoint from a previous run.
            max_pages: Hard limit on number of pages.

        Returns:
            A ``tuple`` of ``(pages, final_checkpoint)``.
        """
        config = get_config()
        overlap_days = config.get_sam_incremental_overlap_days()
        wm = parse_iso_date(watermark)
        start = wm - timedelta(days=overlap_days)
        end = utc_today()
        if (end - start).days > config.get_sam_max_window_days():
            # Clamp start to max window ending today; keep extraction bounded.
            start = end - timedelta(days=config.get_sam_max_window_days())

        incremental_filters = dict(filters or {})
        pages, checkpoint_state = self.extract_initial(
            window_start=start.isoformat(),
            window_end=end.isoformat(),
            filters=incremental_filters,
            page_size=page_size,
            checkpoint=checkpoint,
            max_pages=max_pages,
            **({"on_page": on_page} if on_page is not None else {}),
        )
        checkpoint_state = {
            **checkpoint_state,
            "mode": "incremental",
            "watermark": str(watermark),
            "effective_window_start": start.isoformat(),
            "effective_window_end": end.isoformat(),
            "overlap_days": overlap_days,
        }
        return pages, checkpoint_state
