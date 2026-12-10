from __future__ import annotations

from scripts.preflight.models import CheckResult
from procurex.config.loader import get_config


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
        return CheckResult(
            name="config.runtime",
            status="PASS",
            message="Runtime config loaded and validated",
            details={
                "s3_bucket": bucket,
                "aws_region": region,
                "sam_base_url": base_url,
                "sam_page_size": page_size,
                "sam_max_pages": max_pages,
                "sam_max_window_days": max_window_days,
                "sam_naics": ncode,
            },
        )
    except Exception as exc:
        return CheckResult(
            name="config.runtime",
            status="FAIL",
            message=f"Config validation failed: {exc}",
            details={},
        )
