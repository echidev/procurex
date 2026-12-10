from __future__ import annotations

from procurex.connectors.sam import SamConnector


def test_extract_incremental_uses_overlap_window(monkeypatch):
    connector = SamConnector(api_key="test-key")

    captured = {}

    def fake_extract_initial(self, *, window_start, window_end, filters, page_size, checkpoint=None, max_pages=None):
        captured["window_start"] = window_start
        captured["window_end"] = window_end
        return ([], {"window_start": window_start, "window_end": window_end})

    monkeypatch.setattr(SamConnector, "extract_initial", fake_extract_initial)
    monkeypatch.setattr("procurex.connectors.sam.utc_today", lambda: __import__("datetime").date(2026, 1, 10))

    pages, checkpoint = connector.extract_incremental(
        watermark="2026-01-09",
        filters={"ncode": "541512"},
        page_size=10,
        max_pages=1,
    )
    assert pages == []
    assert captured["window_start"] == "2026-01-08"  # overlap 1 day from config
    assert captured["window_end"] == "2026-01-10"
    assert checkpoint["mode"] == "incremental"
    assert checkpoint["watermark"] == "2026-01-09"
