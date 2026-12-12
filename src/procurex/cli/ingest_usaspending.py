from __future__ import annotations

import argparse
import json
import logging
from typing import Any, cast

from procurex.config.loader import get_config
from procurex.connectors.usaspending import UsaSpendingConnector
from procurex.pipelines.ingest import (
    ExtractionMode,
    _build_canonical_request,
    _idempotency_key,
    run_extract,
    run_extract_rolling,
    split_window_into_batches,
)

logger = logging.getLogger(__name__)

SUPPORTED_ENTITIES = {"transactions", "awards"}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="procurex ingest usaspending", description="Ingest USAspending records")
    parser.add_argument("--mode", choices=["initial", "incremental"], default=None)
    parser.add_argument("--entity", choices=sorted(SUPPORTED_ENTITIES), default="transactions")
    parser.add_argument("--window-start", default=None)
    parser.add_argument("--window-end", default=None)
    parser.add_argument("--watermark", default=None, help="Incremental watermark (ISO date)")
    parser.add_argument("--ncode", default=None, help="NAICS code filter (541512 default; empty disables if no --no-ncode)")
    parser.add_argument("--no-ncode", action="store_true", help="Do not apply NAICS filter")
    parser.add_argument("--page-size", type=int, default=None)
    parser.add_argument("--max-pages", type=int, default=None)
    parser.add_argument("--max-requests", type=int, default=None, help="Accepted for CLI parity; USAspending currently has no quota ledger")
    parser.add_argument("--daily-budget", type=int, default=None, help="Accepted for CLI parity; USAspending currently has no quota ledger")
    parser.add_argument("--request-delay", type=float, default=None, help="Accepted for CLI parity; USAspending currently has no request delay")
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--no-manifest", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--rolling", action="store_true", help="Split a broad initial window into batches <= max window days")
    parser.add_argument("--max-window-days", type=int, default=None)
    return parser


def run_from_args(args: argparse.Namespace) -> dict[str, Any]:
    cfg = get_config()
    mode = cast(ExtractionMode, args.mode or cfg.get_ingest_mode())
    entity = args.entity
    window_start = args.window_start or cfg.get_ingest_window_start()
    window_end = args.window_end or cfg.get_ingest_window_end()
    watermark = args.watermark

    if mode == "incremental" and not watermark and args.resume:
        try:
            from procurex.storage import checkpoints as checkpoint_store

            cp = checkpoint_store.load_checkpoint("usaspending", entity)
            if isinstance(cp, dict):
                watermark = cp.get("watermark") or cp.get("window_end") or cp.get("effective_window_end")
        except Exception:
            logger.debug("Could not resolve watermark from checkpoint", exc_info=True)

    if args.no_ncode:
        ncode: str | None = None
    elif args.ncode is not None:
        ncode = args.ncode if str(args.ncode).strip() != "" else None
    else:
        ncode = cfg.get_sam_naics() or "541512"

    filters = dict(cfg.get_ingest_filters())
    # NAICS filters must not inherit SAM filters under another key unless explicitly set.
    filters.pop("ncode", None)
    if ncode:
        filters["ncode"] = ncode
    else:
        filters.pop("ncode", None)

    page_size = args.page_size or cfg.get_usaspending_page_size()
    max_pages = args.max_pages or cfg.get_usaspending_max_pages()
    max_window_days = int(args.max_window_days) if args.max_window_days is not None else cfg.get_usaspending_max_window_days()
    force = bool(args.force)
    write_manifest = not bool(args.no_manifest)
    rolling = bool(getattr(args, "rolling", False))

    if rolling and mode != "initial":
        raise ValueError("--rolling is supported for --mode initial only")

    if args.dry_run:
        if mode == "initial" and (not window_start or not window_end):
            raise ValueError("window_start and window_end are required for initial mode")
        if mode == "incremental" and not watermark and not args.resume:
            raise ValueError("watermark is required for incremental mode")

        connector = UsaSpendingConnector(entity=entity)
        canonical_request = _build_canonical_request(
            connector=connector,
            mode=mode,
            window_start=window_start,
            window_end=window_end,
            watermark=watermark,
            filters=filters,
            page_size=page_size,
            max_pages=max_pages,
        )
        fingerprint = _idempotency_key(canonical_request)
        rolling_batches = None
        if rolling and mode == "initial":
            rolling_batches = split_window_into_batches(
                str(window_start), str(window_end), max_window_days=max_window_days
            )
        return {
            "status": "dry_run",
            "source": "usaspending",
            "entity": entity,
            "mode": mode,
            "rolling": rolling,
            "max_window_days": max_window_days,
            "batches": rolling_batches,
            "batch_count": len(rolling_batches) if rolling_batches else 1,
            "window_start": window_start,
            "window_end": window_end,
            "watermark": watermark,
            "filters": filters,
            "canonical_request": canonical_request,
            "fingerprint": fingerprint,
            "page_size": page_size,
            "max_pages": max_pages,
            "resume": bool(args.resume),
            "force": force,
            "write_manifest": write_manifest,
        }

    connector = UsaSpendingConnector(entity=entity)
    connector._max_pages_override = max_pages  # type: ignore[attr-defined]
    connector._max_window_days_override = max_window_days  # type: ignore[attr-defined]

    if rolling:
        if bool(args.resume):
            raise ValueError("--resume is not supported with --rolling; rerun rolling to skip completed batches")
        if not window_start or not window_end:
            raise ValueError("window_start and window_end are required for rolling initial extraction")
        return run_extract_rolling(
            connector,
            window_start=str(window_start),
            window_end=str(window_end),
            max_window_days=max_window_days,
            filters=filters,
            page_size=page_size,
            max_pages=max_pages,
            force=force,
            write_manifest=write_manifest,
            run_id_prefix=args.run_id,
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
        force=force,
        write_manifest=write_manifest,
        resume=bool(args.resume),
    )


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    result = run_from_args(args)
    print(json.dumps(result, indent=2, default=str))
    return 0
