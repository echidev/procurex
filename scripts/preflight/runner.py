from __future__ import annotations

from collections.abc import Callable
from typing import Any

from scripts.preflight.checks.aws_auth import check_aws_auth
from scripts.preflight.checks.config import check_runtime_config
from scripts.preflight.checks.env import check_aws_env, check_sam_env
from scripts.preflight.checks.s3_bucket import check_s3_bucket
from scripts.preflight.checks.sam_api import check_sam_api
from scripts.preflight.checks.usaspending_api import (
    check_usaspending_award_api,
    check_usaspending_config,
    check_usaspending_freshness,
    check_usaspending_transaction_api,
)
from scripts.preflight.models import CheckResult

VALID_TARGETS = {"sam", "all", "usaspending"}


def _skip_check(name: str, reason: str) -> CheckResult:
    return CheckResult(name=name, status="SKIP", message=reason, details={})


def _sam_steps(*, write_test: bool, skip_aws: bool, skip_sam_api: bool) -> list[tuple[str, Callable[..., CheckResult]]]:
    steps: list[tuple[str, Callable[..., CheckResult]]] = []

    steps.append(("env.sam_api_key", check_sam_env))
    steps.append(("env.aws_credentials", check_aws_env))
    steps.append(("config.runtime", check_runtime_config))
    steps.append(("sam.api", (lambda: check_sam_api()) if not skip_sam_api else (lambda: _skip_check("sam.api", "SAM API check skipped by flag"))))

    if skip_aws:
        steps.append(("aws.auth", (lambda: _skip_check("aws.auth", "AWS auth check skipped by flag"))))
        steps.append(("s3.bucket", (lambda: _skip_check("s3.bucket", "S3 bucket check skipped by flag"))))
    else:
        steps.append(("aws.auth", check_aws_auth))
        steps.append(("s3.bucket", lambda: check_s3_bucket(write_test=write_test)))

    return steps


def _usaspending_steps() -> list[tuple[str, Callable[..., CheckResult]]]:
    return [
        ("config.usaspending", check_usaspending_config),
        ("usaspending.freshness", check_usaspending_freshness),
        ("usaspending.transaction_api", check_usaspending_transaction_api),
        ("usaspending.award_api", check_usaspending_award_api),
    ]


def _make_steps(*, target: str, write_test: bool, skip_aws: bool, skip_sam_api: bool) -> list[tuple[str, Callable[..., CheckResult]]]:
    if target == "usaspending":
        return _usaspending_steps()
    steps = _sam_steps(write_test=write_test, skip_aws=skip_aws, skip_sam_api=skip_sam_api)
    if target == "all":
        steps.extend(_usaspending_steps())
    return steps


def run_preflight(*, target: str = "sam", write_test: bool = False, skip_aws: bool = False, skip_sam_api: bool = False) -> dict[str, Any]:
    """Run preflight checks for ingestion readiness."""
    if target not in VALID_TARGETS:
        raise ValueError(f"target must be one of {sorted(VALID_TARGETS)}")

    results: list[CheckResult] = []
    for name, func in _make_steps(target=target, write_test=write_test, skip_aws=skip_aws, skip_sam_api=skip_sam_api):
        print(f"[RUN] {name}", flush=True)
        try:
            result = func()
        except Exception as exc:
            result = CheckResult(name=name, status="FAIL", message=f"check raised {exc}", details={})
        print(f"[DONE] {name}: {result.status} - {result.message}", flush=True)
        results.append(result)

    summary = {
        "ok": not any(r.status == "FAIL" for r in results),
        "counts": {
            "PASS": sum(1 for r in results if r.status == "PASS"),
            "FAIL": sum(1 for r in results if r.status == "FAIL"),
            "WARN": sum(1 for r in results if r.status == "WARN"),
            "SKIP": sum(1 for r in results if r.status == "SKIP"),
        },
        "target": target,
        "write_test": write_test,
    }
    return {"summary": summary, "results": [r.to_dict() for r in results]}
