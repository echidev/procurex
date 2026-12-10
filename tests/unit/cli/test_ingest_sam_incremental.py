from __future__ import annotations

from procurex.cli.ingest_sam import build_parser, run_from_args


def test_incremental_dry_run_requires_watermark_without_resume(monkeypatch):
    monkeypatch.delenv("SAM_API_KEY", raising=False)
    parser = build_parser()
    args = parser.parse_args(["--mode", "incremental", "--dry-run"])
    try:
        run_from_args(args)
    except ValueError as exc:
        assert "watermark" in str(exc)
    else:
        raise AssertionError("expected ValueError")
