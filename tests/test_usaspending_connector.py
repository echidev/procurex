"""Tests for the UsaSpendingConnector."""

from typing import Any

import pytest

from procurex.connectors.usaspending import UsaSpendingConnector


class FakeResponse:
    """Minimal mock of :class:`requests.Response` for USAspending POST calls."""

    def __init__(self, json_data: Any, status_code: int = 200):
        self.status_code = status_code
        self._json = json_data

    def json(self) -> Any:  # pragma: no cover
        return self._json


@pytest.fixture
def upload_json_mock(monkeypatch: pytest.MonkeyPatch):
    captured: dict[str, Any] = {}

    def _stub(key: str, payload: Any) -> str:
        captured["key"] = key
        captured["payload_type"] = type(payload).__name__
        return f"s3://bucket/{key}"

    monkeypatch.setattr("procurex.storage.s3.upload_json", _stub)
    return captured


@pytest.fixture
def request_with_retry_mock(monkeypatch: pytest.MonkeyPatch):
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
        # Return a payload mimicking page 1 with hasNext true
        return FakeResponse(
            {
                "results": [
                    {
                        "Award ID": "AWARD-1",
                        "Mod": "0",
                        "Action Date": "2025-01-01",
                        "Transaction Amount": 1000.0,
                        "Recipient Name": "Example Corp",
                        "Recipient UEI": "UEI123",
                        "Awarding Agency": "Test Agency",
                    }
                ],
                "page_metadata": {
                    "page": 1,
                    "hasNext": True,
                    "total": 2,
                },
            }
        )

    monkeypatch.setattr("procurex.connectors.usaspending.request_with_retry", _stub)
    return captured


def test_health_check(request_with_retry_mock, upload_json_mock):
    """Health‑check should return ``status=ok`` and the reported total."""
    connector = UsaSpendingConnector(entity="transactions")
    status = connector.health_check()
    assert status["status"] == "ok"
    assert status["totalCount"] == 2
    payload = request_with_retry_mock["last_kwargs"]["json"]
    assert payload["filters"]["naics_codes"] == ["541512"]
    assert payload["filters"]["time_period"][0]["date_type"] == "last_modified_date"
    assert payload["limit"] == 1
    assert payload["page"] == 1


def test_extract_initial_two_pages(request_with_retry_mock, upload_json_mock):
    """Initial extraction should paginate until the reported total is reached."""
    connector = UsaSpendingConnector(entity="transactions")
    pages, checkpoint = connector.extract_initial(
        window_start="2025-10-01",
        window_end="2025-12-31",
        filters={},
        page_size=1,
        max_pages=10,
    )
    # Mock always returns hasNext=True and total=2, so loop will fetch pages 1 and 2,
    # then stop when page 2's last_successful_page * page_size >= total.
    assert len(pages) == 2
    assert pages[0].page_index == 1
    assert pages[1].page_index == 2
    # last_successful_page should be 2
    assert checkpoint["last_page"] == 2


def test_persist_raw_and_checkpoint(request_with_retry_mock, upload_json_mock):
    """Persistence should use the documented S3 key layout."""
    connector = UsaSpendingConnector(entity="transactions")
    metadata = {
        "run_id": "run-456",
        "ingest_date": "2025-02-01",
        "entity": "transactions",
        "page": 1,
    }
    connector.persist_raw({"dummy": "data"}, metadata)
    # expected S3 key
    expected_key = (
        "raw/source=usaspending/entity=transactions/"
        "ingest_date=2025-02-01/run_id=run-456/page=1.json"
    )
    assert upload_json_mock["key"] == expected_key

    # write_checkpoint
    state = {
        "source": "usaspending",
        "entity": "transactions",
        "last_page": 2,
        "records_seen": 2,
        "window_start": "2025-10-01",
        "window_end": "2025-12-31",
    }
    connector.write_checkpoint = lambda s: None  # type: ignore
    connector.write_checkpoint(state)

    # emit_run_metrics should not raise
    connector.emit_run_metrics({"runtime_ms": 50, "records": 2})


def test_entity_awards():
    """The connector must accept the ``awards`` entity."""
    connector = UsaSpendingConnector(entity="awards")
    assert connector.entity_name == "awards"


def test_transaction_payload_uses_transaction_fields():
    """Transaction payloads must request transaction-specific fields."""
    connector = UsaSpendingConnector(entity="transactions")
    payload = connector._build_payload(
        window_start="2025-01-01",
        window_end="2025-01-31",
        filters={},
        page=1,
        page_size=10,
    )
    assert "Transaction Amount" in payload["fields"]
    assert payload["sort"] == "Action Date"
    assert payload["sort"] in payload["fields"]


def test_award_payload_excludes_transaction_only_fields():
    """Award payloads must not request fields the award endpoint rejects."""
    connector = UsaSpendingConnector(entity="awards")
    payload = connector._build_payload(
        window_start="2025-01-01",
        window_end="2025-01-31",
        filters={},
        page=1,
        page_size=10,
    )
    fields = payload["fields"]
    for banned in ("Mod", "Action Date", "Action Type", "Transaction Amount", "internal_id"):
        assert banned not in fields
    assert payload["sort"] == "Award Amount"
    assert payload["sort"] in fields


def test_award_health_check_uses_award_endpoint_and_fields(request_with_retry_mock, upload_json_mock):
    """Award health checks must hit the award endpoint with award fields."""
    connector = UsaSpendingConnector(entity="awards")
    status = connector.health_check()
    assert status["status"] == "ok"
    assert request_with_retry_mock["last_url"].endswith("/spending_by_award/")
    payload = request_with_retry_mock["last_kwargs"]["json"]
    assert "Transaction Amount" not in payload["fields"]
    assert payload["sort"] == "Award Amount"
