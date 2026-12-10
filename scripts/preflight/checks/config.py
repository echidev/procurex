from __future__ import annotations

from procurex.config.loader import get_config
from scripts.preflight.models import CheckResult


def check_runtime_config() -> CheckResult:
    try:
        cfg = get_config()
        bucket = cfg.get_s3_bucket()
        region = cfg.get_s3_region()
        base_url = cfg.get_sam_base_url()
        page_size = cfg.get_sam_page_size()
        max_pages = cfg.get_sam_max_pages()
        max_window_days = cfg.get_sam_max_window_days()
        ncode = cfg.get_sam_naics()
        daily_budget = cfg.get_sam_daily_request_budget()
        request_delay = cfg.get_sam_request_delay_seconds()
        max_retry_wait = cfg.get_sam_max_retry_wait_seconds()
        max_run_requests = cfg.get_sam_max_requests_per_run()
        status = "PASS"
        message = "Runtime config loaded and validated"
        details = {
            "s3_bucket": bucket,
            "aws_region": region,
            "sam_base_url": base_url,
            "sam_page_size": page_size,
            "sam_max_pages": max_pages,
            "sam_max_window_days": max_window_days,
            "sam_naics": ncode,
            "sam_daily_request_budget": daily_budget,
            "sam_request_delay_seconds": request_delay,
            "sam_max_retry_wait_seconds": max_retry_wait,
            "sam_max_requests_per_run": max_run_requests,
        }
        if daily_budget >= 1000:
            status = "WARN"
            message = "Runtime config loaded; daily budget default is high/unverified for account role"
            details["hint"] = "Set sam.daily_request_budget to observed role quota (or conservative value)."
        return CheckResult(
            name="config.runtime",
            status=status,
            message=message,
            details=details,
        )
    except Exception as exc:
        return CheckResult(
            name="config.runtime",
            status="FAIL",
            message=f"Config validation failed: {exc}",
            details={},
        )
