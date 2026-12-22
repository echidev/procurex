from __future__ import annotations

import argparse
import json
import logging
import os
from typing import Any, cast

from procurex.config.loader import get_config
from procurex.connectors.base import RuntimeOptions
from procurex.connectors.sam import SamConnector
from procurex.pipelines.ingest import (
    ExtractionMode,
    run_extract,
    run_extract_rolling,
    split_window_into_batches,
)

logger = logging.getLogger(__name__)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="procurex ingest sam", description="Ingest SAM.gov opportunities")
    parser.add_argument("--mode", choices=["initial", "incremental"], default=None)
    parser.add_argument("--window-start", default=None)
    parser.add_argument("--window-end", default=None)
    parser.add_argument("--watermark", default=None)
    parser.add_argument("--ncode", default=None)
    parser.add_argument("--page-size", type=int, default=None)
    parser.add_argument("--max-pages", type=int, default=None)
    parser.add_argument("--max-requests", type=int, default=None)
    parser.add_argument("--daily-budget", type=int, default=None)
    parser.add_argument("--request-delay", type=float, default=None)
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--rolling", action="store_true", help="Split a broad initial window into API-safe batches (<= max window days)")
    parser.add_argument("--max-window-days", type=int, default=None, help="Max days per rolling batch (default from config)")
    parser.add_argument("--no-ncode", action="store_true", help="Do not apply NAICS filter")
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--no-manifest", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    return parser


def run_from_args(args: argparse.Namespace) -> dict[str, Any]:
    cfg = get_config()
    mode = cast(ExtractionMode, args.mode or cfg.get_ingest_mode())
    window_start = args.window_start or cfg.get_sam_window_start()
    window_end = args.window_end or cfg.get_sam_window_end()
    watermark = args.watermark
    if getattr(args, "no_ncode", False):
        ncode = None
    elif args.ncode is not None:
        ncode = args.ncode if str(args.ncode).strip() != "" else None
    else:
        ncode = cfg.get_sam_naics()
    filters = dict(cfg.get_ingest_filters())
    if ncode:
        filters["ncode"] = ncode
    else:
        filters.pop("ncode", None)
    page_size = args.page_size or cfg.get_sam_page_size()
    max_pages = args.max_pages or cfg.get_sam_max_pages()
    max_requests = args.max_requests or cfg.get_sam_max_requests_per_run()
    daily_budget = args.daily_budget or cfg.get_sam_daily_request_budget()
    request_delay = args.request_delay if args.request_delay is not None else cfg.get_sam_request_delay_seconds()
    max_retry_wait = cfg.get_sam_max_retry_wait_seconds()
    max_window_days = int(args.max_window_days) if getattr(args, "max_window_days", None) is not None else cfg.get_sam_max_window_days()
    if getattr(args, "rolling", False) and mode != "initial":
        raise ValueError("--rolling is supported for --mode initial only")

    # For incremental resume, allow watermark to be omitted and resolved from checkpoint.
    if mode == "incremental" and not watermark and args.resume:
        try:
            from procurex.storage import checkpoints as checkpoint_store

            cp = checkpoint_store.load_checkpoint("sam_gov", "opportunities")
            if isinstance(cp, dict):
                watermark = cp.get("watermark") or cp.get("window_end") or cp.get("effective_window_end")
        except Exception:
            logger.debug("Could not resolve watermark from checkpoint", exc_info=True)

    if args.dry_run:
        # Validate config-derived values without making network/S3 calls.
        _ = cfg.get_sam_base_url()
        max_days = cfg.get_sam_max_window_days()
        if mode == "initial" and (not window_start or not window_end):
            raise ValueError("window_start and window_end are required for initial mode")
        if mode == "incremental" and not watermark and not args.resume:
            raise ValueError("watermark is required for incremental mode")
        if mode == "initial" and window_start and window_end:
            batches = split_window_into_batches(str(window_start), str(window_end), max_window_days=max_days)
            if len(batches) > 1 and not getattr(args, "rolling", False):
                raise ValueError(
                    f"SAM window exceeds {max_days} days ({len(batches)} batches). Re-run with --rolling."
                )

        effective_window_start = window_start
        effective_window_end = window_end
        overlap_days = cfg.get_sam_incremental_overlap_days() if mode == "incremental" else None
        if mode == "incremental" and watermark:
            from datetime import timedelta

            from procurex.core._util import parse_iso_date, utc_today

            wm = parse_iso_date(str(watermark))
            start = wm - timedelta(days=overlap_days or 0)
            end = utc_today()
            if (end - start).days > cfg.get_sam_max_window_days():
                start = end - timedelta(days=cfg.get_sam_max_window_days())
            effective_window_start = start.isoformat()
            effective_window_end = end.isoformat()

        # Build canonical request + fingerprint (same as pipeline).
        from procurex.pipelines.ingest import _build_canonical_request, _idempotency_key

        dummy = SamConnector(api_key="dry-run-placeholder")
        canonical_request = _build_canonical_request(
            connector=dummy,
            mode=mode,
            window_start=effective_window_start,
            window_end=effective_window_end,
            watermark=watermark,
            filters=filters,
            page_size=page_size,
            max_pages=max_pages,
        )
        fingerprint = _idempotency_key(canonical_request)
        rolling_batches = None
        if getattr(args, "rolling", False) and mode == "initial":
            rolling_batches = split_window_into_batches(
                str(window_start), str(window_end), max_window_days=max_window_days
            )
        return {
            "status": "dry_run",
            "source": "sam_gov",
            "entity": "opportunities",
            "mode": mode,
            "rolling": bool(getattr(args, "rolling", False)),
            "max_window_days": max_window_days,
            "batches": rolling_batches,
            "batch_count": len(rolling_batches) if rolling_batches else 1,
            "window_start": window_start,
            "window_end": window_end,
            "watermark": watermark,
            "effective_window_start": effective_window_start,
            "effective_window_end": effective_window_end,
            "overlap_days": overlap_days,
            "filters": filters,
            "canonical_request": canonical_request,
            "fingerprint": fingerprint,
            "page_size": page_size,
            "max_pages": max_pages,
            "max_requests_per_run": max_requests,
            "daily_request_budget": daily_budget,
            "request_delay_seconds": request_delay,
            "max_retry_wait_seconds": max_retry_wait,
            "quota_note": "SAM daily quota is role-based and not published; daily_request_budget is operator-controlled.",
            "base_url": cfg.get_sam_base_url(),
            "s3_bucket": cfg.get_s3_bucket(),
            "resume": bool(args.resume),
            "force": bool(args.force),
            "write_manifest": not bool(args.no_manifest),
        }

    api_key = os.environ.get(cfg.sam.get("api_key_env", "SAM_API_KEY")) or cfg.get_sam_api_key()
    connector = SamConnector(api_key=api_key, runtime=RuntimeOptions(
        request_delay=request_delay,
        max_requests_per_run=max_requests,
        daily_request_budget=daily_budget,
        max_retry_wait_seconds=max_retry_wait,
    ))
    if getattr(args, "rolling", False):
        return run_extract_rolling(
            connector,
            window_start=str(window_start),
            window_end=str(window_end),
            max_window_days=max_window_days,
            filters=filters,
            page_size=page_size,
            max_pages=max_pages,
            force=bool(args.force),
            write_manifest=not bool(args.no_manifest),
            run_id_prefix=args.run_id,
            resume=bool(args.resume),
        )
    return run_extract(
        connector,
        mode=mode,
        window_start=window_start,
        window_end=window_end,
        watermark=watermark,
        filters=filters,
        page_size=page_size,
        max_pages=max_pages,
        run_id=args.run_id,
        force=bool(args.force),
        write_manifest=not bool(args.no_manifest),
        resume=bool(args.resume),
    )


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    result = run_from_args(args)
    print(json.dumps(result, indent=2, default=str))
    return 0
