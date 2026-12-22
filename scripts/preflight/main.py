from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.preflight.runner import run_preflight


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run PROCUREX preflight checks before ingestion")
    parser.add_argument("--target", choices=["sam", "all", "usaspending"], default="sam")
    parser.add_argument("--format", choices=["text", "json"], default="text")
    parser.add_argument("--write-test", action="store_true", help="Write/delete a small S3 preflight object")
    parser.add_argument("--skip-aws", action="store_true")
    parser.add_argument("--skip-sam-api", action="store_true")
    return parser


def _build_ingest_command() -> str:
    from procurex.config.loader import get_config
    from procurex.core._util import parse_iso_date

    cfg = get_config()
    parts = ["uv run procurex ingest sam"]
    mode = cfg.get_ingest_mode()
    if mode:
        parts += ["--mode", mode]
    window_start = cfg.get_sam_window_start()
    window_end = cfg.get_sam_window_end()
    if window_start and window_end:
        parts += ["--window-start", window_start, "--window-end", window_end]
        max_days = cfg.get_sam_max_window_days()
        if (parse_iso_date(window_end) - parse_iso_date(window_start)).days >= max_days:
            parts += ["--rolling", "--max-window-days", str(max_days)]
    ncode = cfg.get_sam_naics()
    if ncode is None:
        ncode = cfg.get_ingest_filters().get("ncode")
    if ncode:
        parts += ["--ncode", str(ncode)]
    page_size = cfg.get_sam_page_size()
    max_pages = cfg.get_sam_max_pages()
    parts += ["--page-size", str(page_size), "--max-pages", str(max_pages)]
    parts += ["--max-requests", str(cfg.get_sam_max_requests_per_run()), "--daily-budget", str(cfg.get_sam_daily_request_budget())]
    return " ".join(parts)


def _build_usaspending_ingest_command() -> str:
    from procurex.config.loader import get_config
    from procurex.core._util import parse_iso_date

    cfg = get_config()
    parts = ["uv run procurex ingest usaspending"]
    mode = cfg.get_ingest_mode()
    if mode:
        parts += ["--mode", mode]
    window_start = cfg.get_usaspending_window_start()
    window_end = cfg.get_usaspending_window_end()
    if window_start and window_end:
        parts += ["--window-start", window_start, "--window-end", window_end]
        max_days = cfg.get_usaspending_max_window_days()
        if (parse_iso_date(window_end) - parse_iso_date(window_start)).days >= max_days:
            parts += ["--rolling", "--max-window-days", str(max_days)]
    ncode = cfg.get_ingest_filters().get("ncode")
    if ncode:
        parts += ["--ncode", str(ncode)]
    page_size = cfg.get_usaspending_page_size()
    max_pages = cfg.get_usaspending_max_pages()
    parts += ["--page-size", str(page_size), "--max-pages", str(max_pages)]
    return " ".join(parts)


def _print_text(report: dict) -> None:
    for item in report["results"]:
        print(f"[{item['status']}] {item['name']}: {item['message']}")
    summary = report["summary"]
    counts = summary["counts"]
    print(
        "SUMMARY: "
        f"ok={summary['ok']} pass={counts['PASS']} fail={counts['FAIL']} warn={counts['WARN']} skip={counts['SKIP']}"
    )
    if summary["ok"]:
        target = report["summary"]["target"]
        print("Ingat command untuk ingest:")
        if target in {"sam", "all"}:
            print(_build_ingest_command())
        if target in {"usaspending", "all"}:
            print(_build_usaspending_ingest_command())


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.target in {"sam", "all"} and not args.skip_sam_api:
        print("[NOTE] SAM API preflight consumes 1 request quota. Use --skip-sam-api to save quota.", flush=True)
    report = run_preflight(
        target=args.target,
        write_test=bool(args.write_test),
        skip_aws=bool(args.skip_aws),
        skip_sam_api=bool(args.skip_sam_api),
    )
    if args.format == "json":
        print(json.dumps(report, indent=2, default=str))
    else:
        _print_text(report)
    return 0 if report["summary"]["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
