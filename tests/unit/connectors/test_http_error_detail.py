"""Tests for surfacing HTTP error response bodies in connector errors."""

from __future__ import annotations

import pytest

from procurex.connectors.base import ConnectorError
from procurex.connectors.http import request_with_retry


class FakeResp:
    """Minimal response stub for exercising 4xx error detail extraction."""

    def __init__(self, status_code: int, payload=None, text: str = "") -> None:
        self.status_code = status_code
        self._payload = payload
        self.text = text
        self.headers: dict[str, str] = {}

    def json(self):
        if isinstance(self._payload, Exception):
            raise self._payload
        return self._payload


def test_http_400_includes_json_message(monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_request(method, url, timeout=None, **kwargs):
        return FakeResp(400, {"message": "fields are invalid: ['Mod']"})

    monkeypatch.setattr("procurex.connectors.http.requests.request", fake_request)
    with pytest.raises(ConnectorError) as excinfo:
        request_with_retry("POST", "http://example.test", max_retries=0)
    assert "fields are invalid" in str(excinfo.value)


def test_http_400_falls_back_to_text_body(monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_request(method, url, timeout=None, **kwargs):
        return FakeResp(400, ValueError("not json"), text="bad payload")

    monkeypatch.setattr("procurex.connectors.http.requests.request", fake_request)
    with pytest.raises(ConnectorError) as excinfo:
        request_with_retry("POST", "http://example.test", max_retries=0)
    assert "bad payload" in str(excinfo.value)
