from __future__ import annotations

from typing import ClassVar

from procurex.connectors.base import RuntimeOptions
from procurex.connectors.sam import SamConnector


class MalformedResponse:
    status_code = 200
    headers: ClassVar[dict[str, str]] = {}
    content = b'{"broken"'

    def json(self):
        raise ValueError("malformed")


def test_sam_malformed_page_is_retained_for_quarantine(monkeypatch) -> None:
    monkeypatch.setattr("procurex.connectors.sam.time.sleep", lambda _seconds: None)
    monkeypatch.setattr("procurex.connectors.sam.request_with_retry", lambda *a, **k: MalformedResponse())
    monkeypatch.setattr("procurex.storage.request_budget.save_budget", lambda *a, **k: "s3://b/k")
    monkeypatch.setattr("procurex.storage.request_budget.load_budget", lambda *a, **k: None)

    connector = SamConnector(api_key="test", runtime=RuntimeOptions(
        request_delay=0.0,
        daily_request_budget=10,
        max_requests_per_run=1,
    ))

    pages, checkpoint = connector.extract_initial(
        window_start="2026-01-01",
        window_end="2026-01-02",
        filters={"ncode": "541512"},
        page_size=10,
        max_pages=1,
    )
    assert len(pages) == 1
    assert pages[0].parse_error == "malformed_json"
    assert pages[0].raw_bytes == MalformedResponse.content
    assert pages[0].record_count == 0
    assert checkpoint["stop_reason"] == "malformed_json"
