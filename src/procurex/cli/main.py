from __future__ import annotations

import argparse
import json
from collections.abc import Sequence

from procurex.cli import ingest_sam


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
    sam.add_argument("--resume", action="store_true")
    sam.add_argument("--force", action="store_true")
    sam.add_argument("--no-manifest", action="store_true")
    sam.add_argument("--dry-run", action="store_true")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "ingest" and args.ingest_target == "sam":
        result = ingest_sam.run_from_args(args)
        print(json.dumps(result, indent=2, default=str))
        return 0

    parser.print_help()
    return 0
