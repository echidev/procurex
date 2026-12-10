from __future__ import annotations

import uuid

from procurex.config.loader import get_config
from scripts.preflight.models import CheckResult


def check_s3_bucket(*, write_test: bool = False) -> CheckResult:
    try:
        import boto3  # type: ignore[import-untyped]
        from botocore.exceptions import ClientError  # type: ignore[import-untyped]
    except Exception as exc:
        return CheckResult(
            name="s3.bucket",
            status="FAIL",
            message=f"boto3 unavailable: {exc}",
            details={},
        )
    try:
        cfg = get_config()
        bucket = cfg.get_s3_bucket()
        region = cfg.get_s3_region()
        s3 = boto3.client("s3", region_name=region)
        s3.head_bucket(Bucket=bucket)
        details = {"bucket": bucket, "region": region, "head_bucket": True, "write_test": write_test}

        if write_test:
            key = f"preflight/healthcheck-{uuid.uuid4().hex}.json"
            body = b'{"ok":true,"type":"preflight"}'
            s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/json")
            details["write_test_put"] = True
            try:
                s3.delete_object(Bucket=bucket, Key=key)
                details["write_test_delete"] = True
            except Exception as exc:
                return CheckResult(
                    name="s3.bucket",
                    status="FAIL",
                    message=f"S3 write test uploaded but delete failed: {exc}",
                    details={**details, "cleanup_key": key},
                )

        return CheckResult(
            name="s3.bucket",
            status="PASS",
            message="S3 bucket reachable" + (" and write/delete test passed" if write_test else ""),
            details=details,
        )
    except ClientError as exc:
        return CheckResult(
            name="s3.bucket",
            status="FAIL",
            message=f"S3 bucket check failed: {exc}",
            details={},
        )
    except Exception as exc:
        return CheckResult(
            name="s3.bucket",
            status="FAIL",
            message=f"S3 bucket check failed: {exc}",
            details={},
        )
