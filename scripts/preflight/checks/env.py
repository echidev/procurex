from __future__ import annotations

import os
from typing import Any

from scripts.preflight.models import CheckResult


def check_sam_env() -> CheckResult:
    key = os.environ.get("SAM_API_KEY")
    if key and key.strip():
        return CheckResult(
            name="env.sam_api_key",
            status="PASS",
            message="SAM_API_KEY is set",
            details={"present": True},
        )
    return CheckResult(
        name="env.sam_api_key",
        status="FAIL",
        message="SAM_API_KEY is missing or empty",
        details={"present": False, "hint": "Set SAM_API_KEY in environment (do not commit secrets)."},
    )


def check_aws_env() -> CheckResult:
    has_static = bool(os.environ.get("AWS_ACCESS_KEY_ID")) and bool(os.environ.get("AWS_SECRET_ACCESS_KEY"))
    has_profile = bool(os.environ.get("AWS_PROFILE"))
    has_session = bool(os.environ.get("AWS_SESSION_TOKEN"))
    has_web_identity = bool(os.environ.get("AWS_WEB_IDENTITY_TOKEN_FILE")) and bool(os.environ.get("AWS_ROLE_ARN"))
    has_container = bool(os.environ.get("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")) or bool(
        os.environ.get("AWS_CONTAINER_CREDENTIALS_FULL_URI")
    )
    present = has_static or has_profile or has_session or has_web_identity or has_container
    details: dict[str, Any] = {
        "static_credentials_present": has_static,
        "profile_present": has_profile,
        "session_token_present": has_session,
        "web_identity_present": has_web_identity,
        "container_credentials_present": has_container,
        "aws_default_region": os.environ.get("AWS_DEFAULT_REGION") or None,
        "s3_bucket_override": os.environ.get("S3_BUCKET") or None,
    }
    if present:
        return CheckResult(
            name="env.aws_credentials",
            status="PASS",
            message="AWS credential source appears configured",
            details=details,
        )
    return CheckResult(
        name="env.aws_credentials",
        status="WARN",
        message="No obvious AWS credential env vars detected (default chain may still work)",
        details={**details, "hint": "Configure AWS credentials/profile/role before S3 checks."},
    )
