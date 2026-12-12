from __future__ import annotations

from typing import Any

from procurex.config.loader import get_config
from procurex.connectors.base import ConnectorError
from procurex.connectors.http import request_with_retry
from procurex.connectors.usaspending import UsaSpendingConnector
from procurex.core._util import decode_json_object
from scripts.preflight.models import CheckResult

FRESHNESS_URL = "https://api.usaspending.gov/api/v2/awards/last_updated/"
TIMEOUT = (5.0, 30.0)
ALLOWED_DATE_TYPES = {"action_date", "last_modified_date", "date_signed", "new_awards_only"}


def check_usaspending_config() -> CheckResult:
    """Validate USAspending-specific runtime config."""
    try:
        cfg = get_config()
        section = cfg.usaspending
        entities_raw = section.get("entities", ["transactions", "awards"])
        entities = [str(v) for v in entities_raw] if isinstance(entities_raw, list) else [str(entities_raw)]
        page_size = int(section.get("page_size", 100))
        max_pages = int(section.get("max_pages", 100))
        overlap_days = int(section.get("incremental_overlap_days", 7))
        date_type = str(section.get("date_type", "last_modified_date"))
        transaction_url = str(section.get("transaction_url", ""))
        award_url = str(section.get("award_url", ""))

        problems: list[str] = []
        if not entities or "transactions" not in entities:
            problems.append("entities must include 'transactions'")
        if page_size <= 0:
            problems.append("page_size must be > 0")
        if max_pages <= 0:
            problems.append("max_pages must be > 0")
        if overlap_days < 0:
            problems.append("incremental_overlap_days must be >= 0")
        if date_type not in ALLOWED_DATE_TYPES:
            problems.append(f"date_type must be one of {sorted(ALLOWED_DATE_TYPES)}")
        if not transaction_url.startswith("https://"):
            problems.append("transaction_url must be an https URL")
        if not award_url.startswith("https://"):
            problems.append("award_url must be an https URL")

        details: dict[str, Any] = {
            "entities": entities,
            "page_size": page_size,
            "max_pages": max_pages,
            "incremental_overlap_days": overlap_days,
            "date_type": date_type,
            "transaction_url": transaction_url,
            "award_url": award_url,
        }
        if problems:
            return CheckResult(
                name="config.usaspending",
                status="FAIL",
                message="USAspending config validation failed: " + "; ".join(problems),
                details=details,
            )
        return CheckResult(
            name="config.usaspending",
            status="PASS",
            message="USAspending config loaded and validated",
            details=details,
        )
    except Exception as exc:
        return CheckResult(
            name="config.usaspending",
            status="FAIL",
            message=f"USAspending config validation failed: {exc}",
            details={},
        )


def check_usaspending_freshness() -> CheckResult:
    """Check USAspending public freshness endpoint."""
    try:
        response = request_with_retry("GET", FRESHNESS_URL, timeout=TIMEOUT)
        payload = decode_json_object(response, "USAspending")
        last_updated = payload.get("last_updated")
        if not isinstance(last_updated, str) or not last_updated.strip():
            return CheckResult(
                name="usaspending.freshness",
                status="FAIL",
                message="USAspending freshness endpoint returned no last_updated value",
                details={},
            )
        return CheckResult(
            name="usaspending.freshness",
            status="PASS",
            message="USAspending freshness endpoint reachable",
            details={"last_updated": last_updated, "url": FRESHNESS_URL},
        )
    except Exception as exc:
        return CheckResult(
            name="usaspending.freshness",
            status="FAIL",
            message=f"USAspending freshness check failed: {exc}",
            details={},
        )


def check_usaspending_transaction_api() -> CheckResult:
    """Check USAspending transaction search POST endpoint."""
    try:
        connector = UsaSpendingConnector(entity="transactions")
        result = connector.health_check()
        return CheckResult(
            name="usaspending.transaction_api",
            status="PASS",
            message="USAspending transaction search reachable and responded",
            details={
                "status": result.get("status"),
                "totalCount": result.get("totalCount"),
                "quota_cost_requests": 1,
            },
        )
    except ConnectorError as exc:
        return CheckResult(
            name="usaspending.transaction_api",
            status="FAIL",
            message=f"USAspending transaction search failed: {exc}",
            details={},
        )
    except Exception as exc:
        return CheckResult(
            name="usaspending.transaction_api",
            status="FAIL",
            message=f"USAspending transaction search failed: {exc}",
            details={},
        )


def check_usaspending_award_api() -> CheckResult:
    """Check USAspending award search POST endpoint.

    The award endpoint uses a different field set than the transaction endpoint,
    so a dedicated check catches payload regressions that only surface there.
    """
    try:
        connector = UsaSpendingConnector(entity="awards")
        result = connector.health_check()
        return CheckResult(
            name="usaspending.award_api",
            status="PASS",
            message="USAspending award search reachable and responded",
            details={
                "status": result.get("status"),
                "totalCount": result.get("totalCount"),
                "quota_cost_requests": 1,
            },
        )
    except ConnectorError as exc:
        return CheckResult(
            name="usaspending.award_api",
            status="FAIL",
            message=f"USAspending award search failed: {exc}",
            details={},
        )
    except Exception as exc:
        return CheckResult(
            name="usaspending.award_api",
            status="FAIL",
            message=f"USAspending award search failed: {exc}",
            details={},
        )
