"""Tests for USAspending ingest resilience: request delay and 5xx circuit breaker."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from procurex.config.loader import AppConfig, ConfigError
from procurex.connectors.base import ConnectorError
from procurex.connectors.usaspending import UsaSpendingConnector


class FakeResponse:
    """Minimal response stub with the attributes the connector reads."""

    def __init__(self, json_data: Any) -> None:
        self.status_code = 200
        self._json = json_data

    def json(self) -> Any:
        return self._json


def _page_payload() -> dict[str, Any]:
    return {
        "results": [{"Award ID": "A-1"}],
        "page_metadata": {"page": 1, "hasNext": True, "total": 2},
    }


def _write_config(tmp_path: Path, usaspending: str) -> Path:
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    (config_dir / "config.yaml").write_text(f"usaspending:\n{usaspending}", encoding="utf-8")
    (config_dir / "arch.yaml").write_text("{}\n", encoding="utf-8")
    return tmp_path


def test_config_getters_read_usaspending_resilience(tmp_path: Path) -> None:
    root = _write_config(
        tmp_path,
        "  request_delay_seconds: 0.25\n"
        "  circuit_breaker_5xx_limit: 3\n"
        "  circuit_breaker_cooldown_seconds: 12.5\n",
    )
    cfg = AppConfig(root=root)
    assert cfg.get_usaspending_request_delay_seconds() == 0.25
    assert cfg.get_usaspending_circuit_breaker_5xx_limit() == 3
    assert cfg.get_usaspending_circuit_breaker_cooldown_seconds() == 12.5


def test_config_rejects_negative_request_delay(tmp_path: Path) -> None:
    root = _write_config(tmp_path, "  request_delay_seconds: -1\n")
    cfg = AppConfig(root=root)
    with pytest.raises(ConfigError):
        cfg.get_usaspending_request_delay_seconds()


def test_config_rejects_non_positive_circuit_breaker_limit(tmp_path: Path) -> None:
    root = _write_config(tmp_path, "  circuit_breaker_5xx_limit: 0\n")
    cfg = AppConfig(root=root)
    with pytest.raises(ConfigError):
        cfg.get_usaspending_circuit_breaker_5xx_limit()


def test_post_page_recovers_after_transient_5xx(monkeypatch: pytest.MonkeyPatch) -> None:
    """A transient 5xx should be retried and the page then succeeds."""
    calls = {"n": 0}

    def fake_request(method: str, url: str, **kwargs: Any) -> FakeResponse:
        calls["n"] += 1
        if calls["n"] == 1:
            raise ConnectorError("Request failed after retries (last_status=503)")
        return FakeResponse(_page_payload())

    monkeypatch.setattr("procurex.connectors.usaspending.request_with_retry", fake_request)
    monkeypatch.setattr("procurex.connectors.usaspending.time.sleep", lambda _s: None)

    connector = UsaSpendingConnector(entity="transactions")
    connector._circuit_breaker_5xx_limit_override = 3
    connector._circuit_breaker_cooldown_override = 0.0
    connector._request_delay_override = 0.0

    result = connector._post_page({})
    assert calls["n"] == 2
    assert result["page_metadata"]["total"] == 2


def test_post_page_raises_after_bounded_5xx_attempts(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = {"n": 0}

    def fake_request(method: str, url: str, **kwargs: Any) -> FakeResponse:
        calls["n"] += 1
        raise ConnectorError("Request failed after retries (last_status=503)")

    monkeypatch.setattr("procurex.connectors.usaspending.request_with_retry", fake_request)
    monkeypatch.setattr("procurex.connectors.usaspending.time.sleep", lambda _s: None)

    connector = UsaSpendingConnector(entity="transactions")
    connector._circuit_breaker_5xx_limit_override = 2
    connector._circuit_breaker_cooldown_override = 0.0
    connector._request_delay_override = 0.0

    with pytest.raises(ConnectorError):
        connector._post_page({})
    assert calls["n"] == 2


def test_post_page_does_not_retry_client_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = {"n": 0}

    def fake_request(method: str, url: str, **kwargs: Any) -> FakeResponse:
        calls["n"] += 1
        raise ConnectorError("HTTP 400 returned by endpoint: bad fields")

    monkeypatch.setattr("procurex.connectors.usaspending.request_with_retry", fake_request)
    monkeypatch.setattr("procurex.connectors.usaspending.time.sleep", lambda _s: None)

    connector = UsaSpendingConnector(entity="transactions")
    connector._circuit_breaker_5xx_limit_override = 5
    connector._circuit_breaker_cooldown_override = 0.0
    connector._request_delay_override = 0.0

    with pytest.raises(ConnectorError):
        connector._post_page({})
    assert calls["n"] == 1


def test_extract_initial_applies_request_delay_between_pages(monkeypatch: pytest.MonkeyPatch) -> None:
    sleeps: list[float] = []

    def fake_request(method: str, url: str, **kwargs: Any) -> FakeResponse:
        return FakeResponse(_page_payload())

    monkeypatch.setattr("procurex.connectors.usaspending.request_with_retry", fake_request)
    monkeypatch.setattr("procurex.connectors.usaspending.time.sleep", lambda s: sleeps.append(float(s)))

    connector = UsaSpendingConnector(entity="transactions")
    connector._request_delay_override = 0.5
    connector._circuit_breaker_5xx_limit_override = 5
    connector._circuit_breaker_cooldown_override = 0.0

    pages, checkpoint = connector.extract_initial(
        window_start="2025-10-01",
        window_end="2025-12-31",
        filters={},
        page_size=1,
        max_pages=10,
    )

    assert len(pages) == 2
    assert checkpoint["stop_reason"] == "reached_total"
    assert 0.5 in sleeps
