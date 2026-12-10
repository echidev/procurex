from __future__ import annotations

from procurex.config.loader import get_config
from scripts.preflight.models import CheckResult


def _mask_account(account: str) -> str:
    if len(account) <= 4:
        return "****"
    return "*" * (len(account) - 4) + account[-4:]


def check_aws_auth() -> CheckResult:
    try:
        import boto3  # type: ignore[import-untyped]
    except Exception as exc:
        return CheckResult(
            name="aws.auth",
            status="FAIL",
            message=f"boto3 unavailable: {exc}",
            details={},
        )
    try:
        cfg = get_config()
        region = cfg.get_s3_region()
        sts = boto3.client("sts", region_name=region)
        identity = sts.get_caller_identity()
        account = str(identity.get("Account", ""))
        arn = str(identity.get("Arn", ""))
        return CheckResult(
            name="aws.auth",
            status="PASS",
            message="AWS credentials valid (STS GetCallerIdentity succeeded)",
            details={
                "account_id_masked": _mask_account(account) if account else None,
                "arn_present": bool(arn),
                "region": region,
            },
        )
    except Exception as exc:
        return CheckResult(
            name="aws.auth",
            status="FAIL",
            message=f"AWS auth check failed: {exc}",
            details={},
        )
