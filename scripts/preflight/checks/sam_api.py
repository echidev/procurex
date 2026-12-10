from __future__ import annotations

import os

from procurex.connectors.base import ConnectorError
from procurex.connectors.sam import SamConnector
from scripts.preflight.models import CheckResult


def check_sam_api() -> CheckResult:
    api_key = os.environ.get("SAM_API_KEY")
    if not api_key:
        return CheckResult(
            name="sam.api",
            status="FAIL",
            message="SAM API check skipped-to-fail because SAM_API_KEY is missing",
            details={"hint": "Set SAM_API_KEY before running SAM preflight."},
        )
    try:
        connector = SamConnector(api_key=api_key)
        result = connector.health_check()
        return CheckResult(
            name="sam.api",
            status="PASS",
            message="SAM.gov API reachable and responded (consumed 1 request)",
            details={
                "status": result.get("status"),
                "totalRecords": result.get("totalRecords"),
                "endpoint": "sam.gov opportunities search",
                "quota_cost_requests": 1,
            },
        )
    except ConnectorError as exc:
        return CheckResult(
            name="sam.api",
            status="FAIL",
            message=f"SAM.gov API check failed: {exc}",
            details={},
        )
    except Exception as exc:
        return CheckResult(
            name="sam.api",
            status="FAIL",
            message=f"SAM.gov API check failed: {exc}",
            details={},
        )
