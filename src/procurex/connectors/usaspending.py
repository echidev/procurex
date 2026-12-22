"""USAspending.gov API v2 connector.

This module implements the :class:`~procurex.connectors.base.BaseConnector` interface
for the USAspending public APIs, following the design in ``docs/TDD.md`` §4.3.

Two entities are supported via the ``entity`` constructor argument:

* ``"transactions"`` – ``spending_by_transaction`` endpoint
* ``"awards"`` – ``spending_by_award`` endpoint

The connector handles HTTP, pagination, and raw-page persistence.  All
orchestration (run-ID generation, checkpoint writing, metrics emission) lives
in :mod:`procurex.pipelines.ingest`.
"""

from __future__ import annotations

import logging
import re
import time
from collections.abc import Callable, Mapping
from datetime import timedelta
from typing import Any

from procurex.config.loader import get_config
from procurex.connectors.base import BaseConnector, ConnectorError, RawPage, RuntimeOptions
from procurex.connectors.http import request_with_retry
from procurex.core._util import decode_json_object, parse_iso_date, utc_today
from procurex.storage import s3 as s3_helper

logger = logging.getLogger(__name__)

TRANSACTION_URL = "https://api.usaspending.gov/api/v2/search/spending_by_transaction/"
AWARD_URL = "https://api.usaspending.gov/api/v2/search/spending_by_award/"
SOURCE_NAME = "usaspending"
DEFAULT_ENTITY = "transactions"
DEFAULT_PAGE_SIZE = 100
DEFAULT_MAX_PAGES = 100
DEFAULT_INCREMENTAL_OVERLAP_DAYS = 7
TRANSACTION_FIELDS = [
    "Award ID",
    "Mod",
    "Action Date",
    "Action Type",
    "Transaction Amount",
    "Recipient Name",
    "Recipient UEI",
    "Awarding Agency",
    "Awarding Sub Agency",
    "Funding Agency",
    "NAICS",
    "PSC",
    "internal_id",
    "generated_internal_id",
]
# The spending_by_award endpoint rejects transaction-specific fields (e.g. ``Mod``,
# ``Action Date``, ``Transaction Amount``) and requires award fields instead. The
# default award_type_codes (A/B/C/D) are contracts, so contract-specific fields
# such as ``Award Amount`` and ``Start Date`` are valid here.
AWARD_FIELDS = [
    "Award ID",
    "Recipient Name",
    "Recipient UEI",
    "Awarding Agency",
    "Awarding Sub Agency",
    "Funding Agency",
    "NAICS",
    "PSC",
    "Award Amount",
    "Start Date",
    "End Date",
    "Last Modified Date",
    "generated_internal_id",
]
# ``sort`` must reference a field present in the response for the selected entity.
TRANSACTION_SORT = "Action Date"
AWARD_SORT = "Award Amount"
TIMEOUT = (5.0, 30.0)


class UsaSpendingConnector(BaseConnector):
    """Connector for the USAspending.gov v2 public APIs.

    The connector is parameterised by ``entity`` so that the same class can be
    used for both the transaction and award endpoints.  Both endpoints are public
    and require no API key.

    Attributes:
        source_name: ``"usaspending"``.
        entity_name: Either ``"transactions"`` or ``"awards"``.
        default_page_size: Default page size (100).
    """

    source_name = SOURCE_NAME
    default_page_size = DEFAULT_PAGE_SIZE

    def __init__(self, entity: str = DEFAULT_ENTITY, runtime: RuntimeOptions | None = None) -> None:
        """Initialise the USAspending connector.

        Args:
            entity: Either ``"transactions"`` or ``"awards"``.  Defaults to
                ``"transactions"``.
            runtime: Optional runtime tuning options.  When ``None`` the connector
                falls back to the values in ``config.yaml``.

        Raises:
            ConnectorError: If ``entity`` is not one of the two supported values.
        """
        if entity not in {"transactions", "awards"}:
            raise ConnectorError("entity must be 'transactions' or 'awards'")
        self.entity_name = entity

        # Load config for optional overrides (non-secret values)
        config = get_config()
        # Config provides defaults; env vars are not applicable for USAspending
        # since it has no auth.  We read page_size and max_pages from config.
        _page_size = config.get_usaspending_page_size()
        self.default_page_size = _page_size if _page_size > 0 else DEFAULT_PAGE_SIZE

        # Runtime tuning options (supplied by caller, fall back to config defaults)
        self._request_delay_override: float | None = None
        self._circuit_breaker_5xx_limit_override: int | None = None
        self._circuit_breaker_cooldown_override: float | None = None
        self._runtime = runtime or RuntimeOptions()
        # Map runtime fields to the connector's internal override attributes so
        # that existing code that reads ``self._request_delay_override`` etc. still works.
        if self._runtime.request_delay is not None:
            self._request_delay_override = self._runtime.request_delay
        if self._runtime.circuit_breaker_5xx_limit is not None:
            self._circuit_breaker_5xx_limit_override = self._runtime.circuit_breaker_5xx_limit
        if self._runtime.circuit_breaker_cooldown_seconds is not None:
            self._circuit_breaker_cooldown_override = self._runtime.circuit_breaker_cooldown_seconds
        if self._runtime.max_pages is not None:
            self._max_pages_override = self._runtime.max_pages
        if self._runtime.max_window_days is not None:
            self._max_window_days_override = self._runtime.max_window_days
        self._consecutive_5xx = 0
        self._cooldown_pending = False

    def _request_delay_seconds(self) -> float:
        """Return the effective inter-request delay in seconds."""
        if self._request_delay_override is not None:
            return float(self._request_delay_override)
        return get_config().get_usaspending_request_delay_seconds()

    def _circuit_breaker_limit(self) -> int:
        """Return the effective consecutive-5xx threshold."""
        if self._circuit_breaker_5xx_limit_override is not None:
            return int(self._circuit_breaker_5xx_limit_override)
        return get_config().get_usaspending_circuit_breaker_5xx_limit()

    def _circuit_breaker_cooldown(self) -> float:
        """Return the effective cooldown after the circuit breaker trips."""
        if self._circuit_breaker_cooldown_override is not None:
            return float(self._circuit_breaker_cooldown_override)
        return get_config().get_usaspending_circuit_breaker_cooldown_seconds()

    @staticmethod
    def _is_5xx_error(error: ConnectorError) -> bool:
        """Return whether an exhausted-retry error originated from a 5xx status."""
        match = re.search(r"last_status=(\d{3})", str(error))
        return bool(match and 500 <= int(match.group(1)) < 600)

    def _reset_extraction_error_streak(self) -> None:
        """Reset the consecutive-5xx counter after a successful page fetch."""
        self._consecutive_5xx = 0

    def _post_page_with_raw(self, payload: dict[str, Any]) -> tuple[dict[str, Any] | None, bytes, str | None]:
        """POST one page and return parsed payload, raw bytes, and parse error.

        ``request_with_retry`` already retries transient 5xx up to its own
        bounded limit. When those retries are exhausted because the upstream is
        genuinely unhealthy, this method records the failure and, once the
        consecutive-failure threshold is reached, pauses for the configured
        cooldown before retrying the same page.

        Malformed JSON is not retried: the exact response bytes are returned
        together with ``parse_error="malformed_json"`` so the caller can
        quarantine them without losing source evidence.

        Args:
            payload: The USAspending search payload for the current page.

        Returns:
            A tuple ``(parsed_payload, raw_bytes, parse_error)``. ``parsed_payload``
            is ``None`` only when ``parse_error`` is set.

        Raises:
            ConnectorError: When the failure is not a retryable 5xx, or when the
                bounded number of page-level recovery attempts is exhausted.
        """
        max_attempts = max(1, self._circuit_breaker_limit())
        for attempt in range(1, max_attempts + 1):
            try:
                response = request_with_retry(
                    "POST",
                    self._endpoint,
                    json=payload,
                    timeout=TIMEOUT,
                )
            except ConnectorError as exc:
                if not self._is_5xx_error(exc):
                    raise
                self._consecutive_5xx += 1
                if self._consecutive_5xx >= self._circuit_breaker_limit():
                    cooldown = self._circuit_breaker_cooldown()
                    logger.warning(
                        "USAspending circuit breaker tripped after %d consecutive 5xx "
                        "responses; cooling down %.1fs before retrying page",
                        self._consecutive_5xx,
                        cooldown,
                    )
                    if cooldown > 0:
                        time.sleep(cooldown)
                    self._consecutive_5xx = 0
                if attempt >= max_attempts:
                    raise
                delay = self._request_delay_seconds()
                if delay > 0:
                    time.sleep(delay)
                continue
            self._reset_extraction_error_streak()
            raw_bytes = getattr(response, "content", None)
            if not isinstance(raw_bytes, bytes):
                raw_bytes = b""
            try:
                return decode_json_object(response, "USAspending"), raw_bytes, None
            except ConnectorError:
                logger.error("USAspending returned malformed JSON (bytes=%d)", len(raw_bytes))
                return None, raw_bytes, "malformed_json"
        raise ConnectorError("USAspending page recovery attempts exhausted")

    def _post_page(self, payload: dict[str, Any]) -> dict[str, Any]:
        """POST one page and return the parsed payload.

        Raises:
            ConnectorError: If the response cannot be recovered or parsed.
        """
        data, _raw_bytes, parse_error = self._post_page_with_raw(payload)
        if parse_error is not None or data is None:
            raise ConnectorError(f"USAspending returned {parse_error or 'an empty payload'}")
        return data

    @property
    def _endpoint(self) -> str:
        """Return the correct USAspending endpoint URL for the selected entity."""
        config = get_config()
        if self.entity_name == "transactions":
            return config.get_usaspending_transaction_url()
        return config.get_usaspending_award_url()

    def health_check(self) -> dict[str, Any]:
        """Check that the relevant USAspending endpoint is reachable.

        Sends a minimal POST request (one record, seven-day window) and validates
        that the response is parseable JSON containing either
        ``page_metadata.total`` or ``totalCount``.

        Returns:
            A dict with at least ``{"status": "ok", "totalCount": <int>}``.

        Raises:
            ConnectorError: If the HTTP request fails or the payload is malformed.
        """
        today = utc_today()
        start = today - timedelta(days=7)
        payload = self._build_payload(
            window_start=start.isoformat(),
            window_end=today.isoformat(),
            filters={},
            page=1,
            page_size=1,
        )
        response = request_with_retry(
            "POST",
            self._endpoint,
            json=payload,
            timeout=TIMEOUT,
        )
        data = decode_json_object(response, "USAspending")
        total = int(
            data.get("page_metadata", {}).get("total", data.get("totalCount", 0))
        )
        return {"status": "ok", "totalCount": total}

    def fetch_page(self, request_context: Mapping[str, Any]) -> dict[str, Any]:
        """Fetch one page of USAspending results.

        Args:
            request_context: Mapping containing a ``payload`` dict that will be
                sent as the JSON body of the POST request.

        Returns:
            The parsed JSON payload dict.

        Raises:
            ConnectorError: If the HTTP request fails or the response is not valid
                JSON.
        """
        payload = dict(request_context["payload"])
        response = request_with_retry(
            "POST",
            self._endpoint,
            json=payload,
            timeout=TIMEOUT,
        )
        return decode_json_object(response, "USAspending")

    def fetch_award_detail(self, award_generated_id: str) -> dict[str, Any]:
        """Fetch one award detail record by generated_unique_award_id.

        Uses the public ``/api/v2/awards/<id>/`` endpoint and normalizes the
        nested response into the same flat record shape produced by
        ``spending_by_award`` so Bronze ingestion can reuse the same parser.

        Args:
            award_generated_id: USAspending ``generated_unique_award_id``.

        Returns:
            A dict shaped like a ``spending_by_award`` result row.

        Raises:
            ConnectorError: If the request fails or the response is malformed.
        """
        award_id = str(award_generated_id).strip()
        if not award_id:
            raise ConnectorError("award_generated_id is required")
        url = f"https://api.usaspending.gov/api/v2/awards/{award_id}/"
        response = request_with_retry("GET", url, timeout=TIMEOUT)
        data = decode_json_object(response, "USAspending award detail")
        if not isinstance(data, dict):
            raise ConnectorError("USAspending award detail response is not a JSON object")
        return self._normalize_award_detail(data, fallback_generated_id=award_id)

    def search_awards_by_ids(
        self,
        award_ids: list[str],
        *,
        page_size: int = 100,
        window_start: str = "2007-10-01",
        window_end: str | None = None,
    ) -> dict[str, Any]:
        """Search awards by a batch of raw ``Award ID`` values.

        The ``spending_by_award`` endpoint accepts ``filters.award_ids`` (raw
        Award IDs, not generated IDs) together with the required
        ``award_type_codes`` and ``time_period`` filters. This is far cheaper
        than one detail request per award.

        Args:
            award_ids: Raw USAspending ``Award ID`` values (max 100 per call).
            page_size: Records per page (the API caps the useful value at 100).
            window_start: Earliest last-modified date accepted by the API.
            window_end: Latest last-modified date; defaults to today (UTC).

        Returns:
            The parsed search response payload with a ``results`` array.

        Raises:
            ConnectorError: If ``award_ids`` is empty or the request fails.
        """
        ids = [str(a).strip() for a in award_ids if str(a).strip()]
        if not ids:
            raise ConnectorError("award_ids must contain at least one non-empty value")
        from procurex.core._util import utc_today

        end = window_end or utc_today().isoformat()
        payload = {
            "filters": {
                "award_type_codes": ["A", "B", "C", "D"],
                "award_ids": ids,
                "time_period": [
                    {"start_date": window_start, "end_date": end, "date_type": "last_modified_date"}
                ],
            },
            "fields": list(AWARD_FIELDS),
            "page": 1,
            "limit": max(1, min(int(page_size), 100)),
            "sort": AWARD_SORT,
            "order": "desc",
        }
        response = request_with_retry("POST", self._endpoint, json=payload, timeout=TIMEOUT)
        return decode_json_object(response, "USAspending")

    @staticmethod
    def _mapping_section(value: Any) -> dict[str, Any]:
        """Return ``value`` as a string-keyed dict, or an empty dict when it is not a mapping."""
        if not isinstance(value, dict):
            return {}
        return {str(key): item for key, item in value.items()}

    @staticmethod
    def _normalize_award_detail(data: Mapping[str, Any], *, fallback_generated_id: str) -> dict[str, Any]:
        """Map ``/api/v2/awards/<id>/`` detail payload to award-search row shape."""
        recipient = UsaSpendingConnector._mapping_section(data.get("recipient"))
        awarding = UsaSpendingConnector._mapping_section(data.get("awarding_agency"))
        funding = UsaSpendingConnector._mapping_section(data.get("funding_agency"))
        period = UsaSpendingConnector._mapping_section(data.get("period_of_performance"))
        psc = UsaSpendingConnector._mapping_section(data.get("psc_hierarchy"))
        naics = UsaSpendingConnector._mapping_section(data.get("naics_hierarchy"))

        def _agency_name(block: Mapping[str, Any]) -> str | None:
            top = block.get("toptier_agency")
            if isinstance(top, dict):
                name = top.get("name")
                if name:
                    return str(name)
            name = block.get("office_agency_name")
            return str(name) if name else None

        def _sub_agency_name(block: Mapping[str, Any]) -> str | None:
            sub = block.get("subtier_agency")
            if isinstance(sub, dict):
                name = sub.get("name")
                if name:
                    return str(name)
            return None

        def _code_desc(block: Mapping[str, Any], *path: str) -> dict[str, str] | None:
            cur: Any = block
            for key in path:
                if not isinstance(cur, dict):
                    return None
                cur = cur.get(key)
            if not isinstance(cur, dict):
                return None
            code = cur.get("code")
            desc = cur.get("description")
            if code is None and desc is None:
                return None
            return {"code": "" if code is None else str(code), "description": "" if desc is None else str(desc)}

        naics_obj = _code_desc(naics, "base_code")
        if naics_obj is None:
            # Some detail payloads omit hierarchy; fall back to latest_transaction_contract_data
            lt = UsaSpendingConnector._mapping_section(data.get("latest_transaction_contract_data"))
            code = lt.get("naics")
            desc = lt.get("naics_description")
            if code is not None or desc is not None:
                naics_obj = {"code": "" if code is None else str(code), "description": "" if desc is None else str(desc)}

        psc_obj = _code_desc(psc, "base_code")
        if psc_obj is None:
            lt = UsaSpendingConnector._mapping_section(data.get("latest_transaction_contract_data"))
            code = lt.get("product_or_service_code")
            desc = lt.get("product_or_service_description")
            if code is not None or desc is not None:
                psc_obj = {"code": "" if code is None else str(code), "description": "" if desc is None else str(desc)}

        awarding_slug = None
        top = awarding.get("toptier_agency")
        if isinstance(top, dict) and top.get("slug"):
            awarding_slug = str(top.get("slug"))

        return {
            "Award ID": data.get("piid") or data.get("fain") or data.get("uri") or data.get("generated_unique_award_id") or fallback_generated_id,
            "Recipient Name": recipient.get("recipient_name"),
            "Recipient UEI": recipient.get("recipient_uei"),
            "Awarding Agency": _agency_name(awarding),
            "Awarding Sub Agency": _sub_agency_name(awarding),
            "Funding Agency": _agency_name(funding),
            "NAICS": naics_obj,
            "PSC": psc_obj,
            "Award Amount": data.get("total_obligation") if data.get("total_obligation") is not None else data.get("base_and_all_options"),
            "Start Date": period.get("start_date"),
            "End Date": period.get("end_date"),
            "Last Modified Date": period.get("last_modified_date"),
            "generated_internal_id": data.get("generated_unique_award_id") or fallback_generated_id,
            "internal_id": data.get("id"),
            "agency_slug": awarding_slug,
            "awarding_agency_id": awarding.get("id"),
        }

    def persist_raw(
        self, response: Mapping[str, Any], metadata: Mapping[str, Any]
    ) -> str:
        """Persist one raw USAspending page response to S3.

        The S3 key follows the layout prescribed by ``docs/TDD.md`` §5:

        ``raw/source=usaspending/entity=<entity>/ingest_date=YYYY‑MM‑DD/
         run_id=<uuid>/page=<page>.json``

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
            # Configuration errors are actionable as-is; do not mask them.
            raise
        except Exception as exc:  # pragma: no cover
            # boto3 raises several low-level error types; wrap them so callers
            # deal with a single ConnectorError while preserving the cause.
            raise ConnectorError(f"Failed to upload S3 object {key}") from exc

    def write_checkpoint(self, state: Mapping[str, Any]) -> None:
        """Persist the USAspending connector checkpoint to S3.

        The checkpoint file is stored under

        ``checkpoints/source=usaspending/entity=<entity>.json``

        Any field whose name contains ``key`` or ``secret`` is stripped before
        the checkpoint is written, ensuring no credentials are persisted.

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
            # See persist_raw: wrap low-level boto3 errors in ConnectorError.
            raise ConnectorError(f"Failed to write checkpoint S3 object {key}") from exc

    def emit_run_metrics(self, metrics: Mapping[str, Any]) -> None:
        """Emit run metrics for the USAspending extraction.

        The metrics dict is logged at ``INFO`` level.  Any field whose name
        contains ``key`` or ``secret`` is redacted before logging.

        Args:
            metrics: Metrics dict produced by a single extraction run.
        """
        safe: dict[str, Any] = {}
        for key, value in dict(metrics).items():
            if "key" in key.lower() or "secret" in key.lower():
                safe[key] = "<redacted>"
            else:
                safe[key] = value
        logger.info("usaspending run metrics: %s", safe)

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
        """Extract data for the initial full date window.

        Args:
            window_start: ISO-format start date (``YYYY-MM-DD``).
            window_end: ISO-format end date (``YYYY-MM-DD``).
            filters: Free-form filters (``award_type_codes``, ``naics_codes``,
                ``time_period`` overrides, etc.).
            page_size: Records per API page.
            checkpoint: Optional checkpoint from a previous run.
            max_pages: Hard limit on pages; ``None`` uses configured default.
            on_page: Optional callback invoked after each fetched page with
                interim checkpoint state for page-level persistence/resume.

        Returns:
            A ``tuple`` of ``(pages, final_checkpoint)``.

        Raises:
            ConnectorError: If ``page_size`` / ``max_pages`` is not positive.
        """
        from procurex.connectors.base import RawPage

        if page_size <= 0:
            raise ConnectorError("page_size must be a positive integer")
        if max_pages is not None and max_pages <= 0:
            raise ConnectorError("max_pages must be a positive integer if supplied")

        effective_filters = dict(filters or {})
        effective_page_size = page_size if page_size is not None else self.default_page_size
        config = get_config()
        effective_max_pages = max_pages if max_pages is not None else config.get_usaspending_max_pages()
        max_window_days = int(getattr(self, "_max_window_days_override", None) or config.get_usaspending_max_window_days())
        ws = parse_iso_date(str(window_start))
        we = parse_iso_date(str(window_end))
        if ws > we:
            raise ConnectorError("window_start must be <= window_end")
        if (we - ws).days > max_window_days:
            raise ConnectorError(f"USAspending date window exceeds {max_window_days} days")

        start_page = 1
        prior_records_seen = 0
        if checkpoint:
            same_window = (
                str(checkpoint.get("window_start")) == str(window_start)
                and str(checkpoint.get("window_end")) == str(window_end)
            )
            cp_ncode = checkpoint.get("ncode")
            cur_ncode = effective_filters.get("ncode") or effective_filters.get("naics_code")
            same_ncode = (cp_ncode in (None, "")) == (cur_ncode in (None, "")) or str(cp_ncode) == str(cur_ncode)
            same_mode = str(checkpoint.get("mode", "initial")) == "initial"
            if same_window and same_ncode and same_mode:
                try:
                    start_page = int(checkpoint.get("next_page", int(checkpoint.get("last_page", 0)) + 1))
                except (TypeError, ValueError):
                    start_page = 1
                start_page = max(1, start_page)
                try:
                    prior_records_seen = int(checkpoint.get("records_seen", 0) or 0)
                except (TypeError, ValueError):
                    prior_records_seen = 0

        payload = self._build_payload(
            window_start=window_start,
            window_end=window_end,
            filters=effective_filters,
            page=start_page,
            page_size=effective_page_size,
        )

        all_pages: list[RawPage] = []
        total_records_from_api = 0
        records_received = prior_records_seen
        last_page_seen = start_page - 1

        stop_reason: str | None = None
        last_has_next: bool | None = None
        page_num = start_page - 1
        request_delay = self._request_delay_seconds()
        for page_num in range(start_page, effective_max_pages + 1):
            payload["page"] = page_num

            # Throttle between requests: heavy multi-page transaction queries have
            # triggered upstream HTTP 503 when issued back-to-back.
            if request_delay > 0 and page_num > start_page:
                time.sleep(request_delay)

            data, raw_bytes, parse_error = self._post_page_with_raw(payload)
            if data is None:
                data = {}

            page_metadata = data.get("page_metadata", {})
            total_from_meta = page_metadata.get("total", 0)
            total_from_root = data.get("totalCount", 0)
            total_records_from_api = max(total_from_meta, total_from_root)

            results = data.get("results", data.get("data", []))
            record_count = len(results) if isinstance(results, list) and parse_error is None else 0

            page = RawPage(
                entity=self.entity_name,
                page_index=page_num,
                request_context={"payload": dict(payload)},
                payload=data,
                record_count=record_count,
                raw_bytes=raw_bytes or None,
                parse_error=parse_error,
            )
            all_pages.append(page)
            records_received += record_count
            last_page_seen = page_num

            has_next = page_metadata.get("hasNext")
            if has_next is None:
                has_next = page_metadata.get("has_next")
            last_has_next = bool(has_next) if has_next is not None else None

            if on_page is not None:
                on_page(
                    page,
                    {
                        "last_page": last_page_seen,
                        "next_page": last_page_seen + 1,
                        "records_seen": records_received,
                        "window_start": window_start,
                        "window_end": window_end,
                        "stop_reason": stop_reason,
                        "has_next": last_has_next,
                        "status": "running",
                    },
                )

            if parse_error:
                stop_reason = parse_error
                break
            if record_count <= 0:
                stop_reason = "empty_page"
                break
            if last_has_next is False:
                stop_reason = "no_more_pages"
                break
            if total_records_from_api > 0 and records_received >= total_records_from_api:
                stop_reason = "reached_total"
                break
            if last_has_next is None and record_count < effective_page_size:
                stop_reason = "short_page"
                break
            if page_num >= effective_max_pages:
                stop_reason = "max_pages_reached"
                break
        else:
            if all_pages:
                stop_reason = "max_pages_reached"

        last_page_seen = page_num if all_pages else start_page - 1
        final_checkpoint = {
            "last_page": last_page_seen,
            "next_page": last_page_seen + 1,
            "records_seen": records_received,
            "window_start": window_start,
            "window_end": window_end,
            "stop_reason": stop_reason,
            "has_next": last_has_next,
        }
        if stop_reason == "max_pages_reached" and last_has_next is not False:
            final_checkpoint["status"] = "truncated"
        return all_pages, final_checkpoint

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
        """Extract data incrementally using a watermark date as the window start.

        Args:
            watermark: ISO-format date used as the lower bound of the window.
            filters: Additional free-form filters.
            page_size: Number of records per API page.
            checkpoint: Optional checkpoint from a previous run.
            max_pages: Hard limit on the number of pages to fetch.

        Returns:
            A ``tuple`` of ``(pages, final_checkpoint)``.
        """
        config = get_config()
        overlap_days_override = getattr(self, "_overlap_days_override", None)
        overlap_days = int(overlap_days_override) if overlap_days_override is not None else config.get_usaspending_incremental_overlap_days()
        wm = parse_iso_date(str(watermark))
        end = utc_today()
        start = wm - timedelta(days=overlap_days)
        max_window_days = int(getattr(self, "_max_window_days_override", None) or config.get_usaspending_max_window_days())
        if (end - start).days > max_window_days:
            start = end - timedelta(days=max_window_days)
        pages, checkpoint_state = self.extract_initial(
            window_start=start.isoformat(),
            window_end=end.isoformat(),
            filters=filters,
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

    def _build_payload(
        self,
        *,
        window_start: str,
        window_end: str,
        filters: Mapping[str, Any],
        page: int,
        page_size: int,
    ) -> dict[str, Any]:
        """Build the JSON payload for a USAspending POST request.

        The payload structure follows USAspending's expected fields plus any
        free-form filters supplied by the caller.

        Args:
            window_start: ISO-format start date (``YYYY-MM-DD``).
            window_end: ISO-format end date (``YYYY-MM-DD``).
            filters: Free-form filters.
            page: Page number (1-indexed).
            page_size: Records per page.

        Returns:
            A dict serialisable as JSON for the POST body.
        """
        # Base fields expected by USAspending API
        config = get_config()
        date_type = str(filters.get("date_type") or config.get_usaspending_date_type() or "last_modified_date")
        naics_codes_raw = filters.get("naics_codes")
        if naics_codes_raw is None and ("ncode" in filters or "naics_code" in filters):
            explicit = filters.get("ncode") if "ncode" in filters else filters.get("naics_code")
            naics_codes_raw = explicit
        if naics_codes_raw is None:
            default_naics = str((config.usaspending.get("naics") if isinstance(config.usaspending, dict) else None) or config.get_sam_naics() or "541512")
            naics_codes = [default_naics]
        elif naics_codes_raw == "":
            naics_codes = []
        elif isinstance(naics_codes_raw, dict):
            # Contract shows require/exclude object, but live API v2 rejects it.
            # Normalize to the live-accepted array form.
            require = naics_codes_raw.get("require", [])
            naics_codes = (
                [str(v) for v in require]
                if isinstance(require, list)
                else [str(require)]
            )
        elif isinstance(naics_codes_raw, str):
            naics_codes = [naics_codes_raw]
        else:
            naics_codes = [str(v) for v in naics_codes_raw]

        request_filters: dict[str, Any] = {
            "award_type_codes": filters.get("award_type_codes", ["A", "B", "C", "D"]),
            "time_period": [
                {
                    "start_date": window_start,
                    "end_date": window_end,
                    "date_type": date_type,
                }
            ],
        }
        if naics_codes:
            request_filters["naics_codes"] = naics_codes

        fields, sort_field = self._fields_and_sort()
        request_payload: dict[str, Any] = {
            "filters": request_filters,
            "fields": fields,
            "page": page,
            "limit": page_size,
            "sort": sort_field,
            "order": "desc",
        }

        if "contract_type_codes" in filters:
            request_payload["filters"]["contract_type_codes"] = filters["contract_type_codes"]

        return request_payload

    def _fields_and_sort(self) -> tuple[list[str], str]:
        """Return endpoint-specific ``fields`` and ``sort`` for the selected entity.

        The transaction and award search endpoints accept different field sets and
        reject unknown fields with HTTP 400, so the payload must not share a single
        field list across both endpoints.
        """
        if self.entity_name == "awards":
            return list(AWARD_FIELDS), AWARD_SORT
        return list(TRANSACTION_FIELDS), TRANSACTION_SORT