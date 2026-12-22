from __future__ import annotations

import argparse
import json
from collections.abc import Sequence

from procurex.cli import ingest_sam, ingest_usaspending


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="procurex")
    sub = parser.add_subparsers(dest="command")

    ingest = sub.add_parser("ingest", help="Run ingestion commands")
    ingest_sub = ingest.add_subparsers(dest="ingest_target")

    sam = ingest_sub.add_parser("sam", help="Ingest SAM.gov opportunities")
    sam.add_argument("--mode", choices=["initial", "incremental"], default=None)
    sam.add_argument("--window-start", default=None)
    sam.add_argument("--window-end", default=None)
    sam.add_argument("--watermark", default=None, help="Incremental watermark (ISO date). Optional when --resume and checkpoint has watermark.")
    sam.add_argument("--ncode", default=None)
    sam.add_argument("--page-size", type=int, default=None)
    sam.add_argument("--max-pages", type=int, default=None)
    sam.add_argument("--max-requests", type=int, default=None)
    sam.add_argument("--daily-budget", type=int, default=None)
    sam.add_argument("--request-delay", type=float, default=None)
    sam.add_argument("--run-id", default=None)
    sam.add_argument("--rolling", action="store_true", help="Split a broad initial window into API-safe batches (<= max window days)")
    sam.add_argument("--max-window-days", type=int, default=None, help="Max days per rolling batch (default from config)")
    sam.add_argument("--no-ncode", action="store_true", help="Do not apply NAICS filter")
    sam.add_argument("--resume", action="store_true")
    sam.add_argument("--force", action="store_true")
    sam.add_argument("--no-manifest", action="store_true")
    sam.add_argument("--dry-run", action="store_true")

    usaspending = ingest_sub.add_parser(
        "usaspending", help="Ingest USAspending records"
    )
    usaspending.add_argument("--mode", choices=["initial", "incremental"], default=None)
    usaspending.add_argument("--entity", choices=sorted({"transactions", "awards"}), default="transactions")
    usaspending.add_argument("--window-start", default=None)
    usaspending.add_argument("--window-end", default=None)
    usaspending.add_argument("--watermark", default=None, help="Incremental watermark (ISO date). Optional when --resume and checkpoint has watermark.")
    usaspending.add_argument("--ncode", default=None, help="NAICS code filter (541512 default; empty disables if no --no-ncode)")
    usaspending.add_argument("--no-ncode", action="store_true", help="Do not apply NAICS filter")
    usaspending.add_argument("--page-size", type=int, default=None)
    usaspending.add_argument("--max-pages", type=int, default=None)
    usaspending.add_argument("--max-requests", type=int, default=None, help="Reserved; USAspending has no quota ledger (use --max-pages)")
    usaspending.add_argument("--daily-budget", type=int, default=None, help="Reserved; USAspending has no quota ledger (use --max-pages)")
    usaspending.add_argument("--request-delay", type=float, default=None, help="Seconds to wait between consecutive USAspending page requests.")
    usaspending.add_argument("--run-id", default=None)
    usaspending.add_argument("--resume", action="store_true")
    usaspending.add_argument("--force", action="store_true")
    usaspending.add_argument("--no-manifest", action="store_true")
    usaspending.add_argument("--dry-run", action="store_true")
    usaspending.add_argument("--rolling", action="store_true", help="Split a broad initial window into batches <= max window days")
    usaspending.add_argument("--max-window-days", type=int, default=None, help="Max days per rolling batch (default from config)")
    usaspending.add_argument("--bulk-mode", choices=["status", "download"], default=None,
                        help="Bulk download mode: check status only, or download zip after completion.")
    usaspending.add_argument("--bulk-wait-seconds", type=int, default=30,
                        help="Polling interval in seconds.")
    usaspending.add_argument("--bulk-max-wait", type=int, default=86400,
                        help="Max wait seconds for job completion (default 24h).")
    usaspending.add_argument("--bulk-resume", action="store_true",
                        help="Resume a previously submitted bulk job (use with --bulk-job-id).")
    usaspending.add_argument("--bulk-job-id", type=str, default=None,
                        help="Job ID to resume (requires --bulk-resume).")
    usaspending.add_argument("--backfill-missing-awards", action="store_true",
                        help="Backfill award observations missing from bronze by fetching award detail per generated_internal_id.")
    usaspending.add_argument("--award-ids-file", default=None,
                        help="Path to file with missing award IDs (CSV/JSONL/text).")
    usaspending.add_argument("--award-id-batch-size", type=int, default=50,
                        help="Awards per output JSON page during backfill.")
    usaspending.add_argument("--award-id-limit", type=int, default=None,
                        help="Max missing award IDs to process.")
    usaspending.add_argument("--catalog", default=None, help="Unity Catalog name for Databricks award backfill.")
    usaspending.add_argument("--databricks-host", default=None, help="Databricks workspace HTTPS host for award backfill.")
    usaspending.add_argument("--databricks-warehouse-id", default=None, help="Databricks SQL warehouse id for award backfill.")
    usaspending.add_argument("--databricks-profile", default=None, help="Databricks CLI profile used to obtain a token.")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "ingest" and args.ingest_target == "sam":
        result = ingest_sam.run_from_args(args)
        print(json.dumps(result, indent=2, default=str))
        return 0

    if args.command == "ingest" and args.ingest_target == "usaspending":
        result = ingest_usaspending.run_from_args(args)
        print(json.dumps(result, indent=2, default=str))
        return 0

    parser.print_help()
    return 0
