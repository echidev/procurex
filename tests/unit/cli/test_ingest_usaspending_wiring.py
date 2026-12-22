"""Tests for the ``procurex ingest usaspending`` CLI wiring."""

from __future__ import annotations

import argparse

from procurex.cli import ingest_sam, ingest_usaspending
from procurex.cli.main import build_parser


def _option_strings(parser: argparse.ArgumentParser) -> set[str]:
    options: set[str] = set()
    for action in parser._actions:
        options.update(action.option_strings)
    return options


def _ingest_subparsers() -> argparse._SubParsersAction:
    parser = build_parser()
    top = next(
        action
        for action in parser._actions
        if isinstance(action, argparse._SubParsersAction)
    )
    ingest = top.choices["ingest"]
    return next(
        action
        for action in ingest._actions
        if isinstance(action, argparse._SubParsersAction)
    )


def test_usaspending_subcommand_registered():
    assert "usaspending" in _ingest_subparsers().choices


def test_usaspending_parser_matches_module_parser():
    registered = _ingest_subparsers().choices["usaspending"]
    expected = ingest_usaspending.build_parser()
    assert _option_strings(registered) == _option_strings(expected)


def test_sam_parser_matches_module_parser():
    registered = _ingest_subparsers().choices["sam"]
    expected = ingest_sam.build_parser()
    assert _option_strings(registered) == _option_strings(expected)


def test_usaspending_rolling_dry_run(monkeypatch):
    monkeypatch.delenv("S3_BUCKET", raising=False)
    args = _ingest_subparsers().choices["usaspending"].parse_args(
        [
            "--mode",
            "initial",
            "--window-start",
            "2025-01-01",
            "--window-end",
            "2025-12-31",
            "--max-window-days",
            "90",
            "--rolling",
            "--dry-run",
        ]
    )
    result = ingest_usaspending.run_from_args(args)
    assert result["status"] == "dry_run"
    assert result["source"] == "usaspending"
    assert result["rolling"] is True
    assert result["batch_count"] > 1

def test_usaspending_rolling_accepts_resume_in_dry_run(monkeypatch):
    monkeypatch.delenv("S3_BUCKET", raising=False)
    args = _ingest_subparsers().choices["usaspending"].parse_args(
        [
            "--mode",
            "initial",
            "--window-start",
            "2025-01-01",
            "--window-end",
            "2025-12-31",
            "--max-window-days",
            "90",
            "--rolling",
            "--resume",
            "--dry-run",
        ]
    )
    result = ingest_usaspending.run_from_args(args)
    assert result["status"] == "dry_run"
    assert result["resume"] is True
