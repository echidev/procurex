from __future__ import annotations

from procurex.cli.ingest_sam import build_parser, run_from_args


def test_dry_run_does_not_require_api_key(monkeypatch):
    monkeypatch.delenv("SAM_API_KEY", raising=False)
    parser = build_parser()
    args = parser.parse_args(["--mode", "initial", "--window-start", "2025-01-01", "--window-end", "2025-01-31", "--ncode", "541512", "--max-pages", "1", "--page-size", "100", "--dry-run"])
    result = run_from_args(args)
    assert result["status"] == "dry_run"
    assert result["source"] == "sam_gov"
    assert result["filters"]["ncode"] == "541512"
    assert "api_key" not in str(result).lower() or result.get("api_key") is None
