from __future__ import annotations

import pytest
import requests

from procurex.cli.ingest_usaspending import _query_missing_award_ids_from_databricks
from procurex.connectors.base import ConnectorError
from procurex.connectors.http import request_with_retry


def test_http_connection_error_redacts_api_key(monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_request(method, url, timeout=None, **kwargs):
        raise requests.ConnectionError(
            "HTTPSConnectionPool(host='api.sam.gov'): Max retries exceeded with url: "
            "/opportunities/v2/search?postedFrom=01/01/2026&api_key=SUPER_SECRET_KEY"
        )

    monkeypatch.setattr("procurex.connectors.http.requests.request", fake_request)
    monkeypatch.setattr("procurex.connectors.http.time.sleep", lambda _seconds: None)

    with pytest.raises(ConnectorError) as excinfo:
        request_with_retry("GET", "https://api.sam.gov/opportunities/v2/search", max_retries=0)

    message = str(excinfo.value)
    assert "SUPER_SECRET_KEY" not in message
    assert "api_key=<redacted>" in message


def test_backfill_rejects_missing_databricks_configuration() -> None:
    with pytest.raises(ValueError, match="Databricks host and warehouse id are required"):
        _query_missing_award_ids_from_databricks(catalog="procurex", host=None, warehouse_id=None)


def test_backfill_rejects_non_https_host() -> None:
    with pytest.raises(ValueError, match="https"):
        _query_missing_award_ids_from_databricks(
            catalog="procurex",
            host="http://example.test",
            warehouse_id="abc",
        )
