"""Tests for the SamConnector."""

from typing import Any

import pytest

from procurex.connectors.base import ConnectorError
from procurex.connectors.sam import SamConnector


class FakeResponse:
    """A minimal mock of :class:`requests.Response`."""

    def __init__(self, json_data: Any, status_code: int = 200):
        self.status_code = status_code
        self._json = json_data

    def json(self) -> Any:  # pragma: no cover
        return self._json


@pytest.fixture
def upload_json_mock(monkeypatch: pytest.MonkeyPatch):
    """Replace s3_helper.upload_json with a capturing stub."""
    captured: dict[str, Any] = {}

    def _stub(key: str, payload: Any) -> str:
        captured["key"] = key
        captured["payload_type"] = type(payload).__name__
        return f"s3://bucket/{key}"

    monkeypatch.setattr("procurex.storage.s3.upload_json", _stub)
    return captured


@pytest.fixture
def request_with_retry_mock(monkeypatch: pytest.MonkeyPatch):
    """Replace request_with_retry so tests can control the response."""
    captured: dict[str, Any] = {}

    def _stub(
        method: str,
        url: str,
        *,
        max_retries: int = 3,
        backoff_seconds: float = 1.0,
        timeout: tuple[float, float] = (5.0, 30.0),
        **kwargs: Any,
    ) -> FakeResponse:
        captured["last_url"] = url
        captured["last_kwargs"] = kwargs
        return FakeResponse(
            {
                "totalRecords": 2,
                "limit": 1,
                "offset": int(kwargs.get("params", {}).get("offset", 0)),
                "opportunitiesData": [
                    {
                        "noticeId": "abc123",
                        "title": "Test opportunity",
                        "postedDate": "2025-01-01",
                        "type": "Solicitation",
                        "naicsCode": "541512",
                    }
                ],
            }
        )

    monkeypatch.setattr("procurex.connectors.sam.request_with_retry", _stub)
    return captured


def test_health_check(request_with_retry_mock: Any, upload_json_mock: Any):
    """Health-check should return ``status=ok`` and the reported total."""
    connector = SamConnector(api_key="test-key")
    status = connector.health_check()
    assert status["status"] == "ok"
    assert status["totalRecords"] == 2


def test_extract_initial_with_mocked_s3(request_with_retry_mock, upload_json_mock):
    """Initial extraction should paginate until the reported total is reached."""
    connector = SamConnector(api_key="test-key")
    pages, checkpoint = connector.extract_initial(
        window_start="2025-01-01",
        window_end="2025-12-31",
        filters={},
        page_size=1,
        max_pages=10,
    )
    assert len(pages) == 2
    assert pages[0].page_index == 0
    assert pages[1].page_index == 1
    assert checkpoint["last_offset"] == 2
    assert checkpoint["next_offset"] == 2


def test_persist_raw_and_checkpoint(request_with_retry_mock, upload_json_mock):
    """Persistence should use the documented S3 key layout."""
    connector = SamConnector(api_key="test-key")
    metadata = {
        "run_id": "run-123",
        "ingest_date": "2025-01-15",
        "entity": "opportunities",
        "page": 0,
    }
    connector.persist_raw({"dummy": "data"}, metadata)
    expected_key = "raw/source=sam_gov/entity=opportunities/ingest_date=2025-01-15/run_id=run-123/page=0.json"
    assert upload_json_mock["key"] == expected_key
    state = {
        "source": "sam_gov",
        "entity": "opportunities",
        "last_offset": 2,
        "records_seen": 2,
        "window_start": "2025-01-01",
        "window_end": "2025-12-31",
    }
    connector.write_checkpoint = lambda s: None  # type: ignore
    connector.write_checkpoint(state)
    connector.emit_run_metrics({"runtime_ms": 100, "records": 2})


def test_connector_error_on_missing_key():
    """An empty API key must raise :class:`ConnectorError`."""
    with pytest.raises(ConnectorError):
        SamConnector(api_key="")  # type: ignore


def test_extract_initial_applies_naics_filter(request_with_retry_mock, upload_json_mock):
    connector = SamConnector(api_key="test-key")
    connector.extract_initial(
        window_start="2025-01-01",
        window_end="2025-12-31",
        filters={"ncode": "541512"},
        page_size=1,
        max_pages=1,
    )
    params = request_with_retry_mock["last_kwargs"]["params"]
    assert params["ncode"] == "541512"
    assert "api_key" not in request_with_retry_mock["last_kwargs"].get("headers", {})


def test_extract_initial_rejects_window_over_one_year(upload_json_mock):
    connector = SamConnector(api_key="test-key")
    with pytest.raises(ConnectorError):
        connector.extract_initial(
            window_start="2024-01-01",
            window_end="2026-01-02",
            filters={},
            page_size=1,
            max_pages=1,
        )
