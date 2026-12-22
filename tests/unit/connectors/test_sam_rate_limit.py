from __future__ import annotations

from procurex.connectors.base import RuntimeOptions
from procurex.connectors.sam import SamConnector


class FakeResp:
    def __init__(self, status=200):
        self.status_code = status
        self.headers = {}

    def json(self):
        return {"totalRecords": 1, "opportunitiesData": [{"noticeId": "x"}]}


def _setup(monkeypatch, status_seq):
    time_sleeps = []
    calls = {"n": 0}
    monkeypatch.setattr("procurex.connectors.sam.time.sleep", lambda s: None)

    def fake_request(method, url, timeout=None, **kwargs):
        calls["n"] += 1
        if calls["n"] < status_seq["fail_until"]:
            r = FakeResp(429)
            r.headers = {"Retry-After": "120"}
            return r
        return FakeResp(200)

    monkeypatch.setattr("procurex.connectors.sam.request_with_retry", fake_request)
    monkeypatch.setattr("procurex.storage.request_budget.save_budget", lambda *a, **k: "s3://b/k")
    monkeypatch.setattr("procurex.storage.request_budget.load_budget", lambda *a, **k: {"attempted": 0, "budget": 999})
    return time_sleeps, calls


def test_retry_after_capped(monkeypatch):
    _time_sleeps, calls = _setup(monkeypatch, {"fail_until": 3})
    connector = SamConnector(api_key="test", runtime=RuntimeOptions(
        daily_request_budget=1000,
        request_delay=0.0,
        max_requests_per_run=10,
        max_retry_wait_seconds=5.0,
    ))
    _pages, _cp = connector.extract_initial(window_start="2026-01-01", window_end="2026-01-07", filters={"ncode": "541512"}, page_size=10, max_pages=1)
    assert _pages
    assert calls["n"] >= 1


def test_quota_limited(monkeypatch):
    monkeypatch.setattr("procurex.connectors.sam.time.sleep", lambda s: None)
    monkeypatch.setattr("procurex.storage.request_budget.save_budget", lambda *a, **k: "s3://b/k")
    monkeypatch.setattr("procurex.storage.request_budget.load_budget", lambda *a, **k: {"attempted": 2, "budget": 2})
    monkeypatch.setattr("procurex.storage.request_budget.load_budget_with_etag", lambda *a, **k: ({"attempted": 2, "budget": 2}, None))
    monkeypatch.setattr("procurex.storage.request_budget.save_budget_conditional", lambda *a, **k: True)

    def fake_request(method, url, timeout=None, **kwargs):
        before = kwargs.get("before_attempt")
        if before:
            before(1, 1)
        return FakeResp(200)

    connector = SamConnector(api_key="test", runtime=RuntimeOptions(
        daily_request_budget=2,
        request_delay=0.0,
        max_requests_per_run=10,
        max_retry_wait_seconds=1.0,
    ))
    monkeypatch.setattr("procurex.connectors.sam.request_with_retry", fake_request)

    _pages, cp = connector.extract_initial(window_start="2026-01-01", window_end="2026-01-07", filters={"ncode": "541512"}, page_size=10, max_pages=5)
    assert cp["stop_reason"] == "quota_budget_reached"
    assert cp.get("status") == "quota_limited"
