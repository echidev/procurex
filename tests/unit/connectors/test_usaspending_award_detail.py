"""Tests for the USAspending award-detail backfill normalization."""

from __future__ import annotations

from typing import Any

import pytest

from procurex.connectors import usaspending
from procurex.connectors.usaspending import UsaSpendingConnector


class _FakeResponse:
    def __init__(self, payload: Any, status_code: int = 200) -> None:
        self._payload = payload
        self.status_code = status_code

    def json(self) -> Any:
        return self._payload


@pytest.fixture
def detail_payload() -> dict[str, Any]:
    return {
        "id": 144841226,
        "generated_unique_award_id": "CONT_AWD_N6883623F7BV0_9700_N0003920D0054_9700",
        "piid": "N6883623F7BV0",
        "total_obligation": 4358.88,
        "recipient": {
            "recipient_name": "LEIDOS, INC.",
            "recipient_uei": "UE9QJD4KK1L6",
        },
        "awarding_agency": {
            "id": 1174,
            "toptier_agency": {"name": "Department of Defense", "slug": "department-of-defense"},
            "subtier_agency": {"name": "Department of the Navy"},
        },
        "funding_agency": {
            "toptier_agency": {"name": "Department of Defense"},
        },
        "period_of_performance": {
            "start_date": "2023-10-01",
            "end_date": "2024-09-30",
            "last_modified_date": "2025-04-26",
        },
        "naics_hierarchy": {"base_code": {"code": "541512", "description": "Computer Systems Design Services"}},
        "psc_hierarchy": {"base_code": {"code": "DJ01", "description": "IT services"}},
    }


def test_fetch_award_detail_normalizes_to_search_row_shape(monkeypatch, detail_payload):
    captured: dict[str, Any] = {}

    def _fake_request(method: str, url: str, **kwargs: Any) -> _FakeResponse:
        captured["method"] = method
        captured["url"] = url
        return _FakeResponse(detail_payload)

    monkeypatch.setattr(usaspending, "request_with_retry", _fake_request)

    connector = UsaSpendingConnector(entity="awards")
    row = connector.fetch_award_detail("CONT_AWD_N6883623F7BV0_9700_N0003920D0054_9700")

    assert captured["method"] == "GET"
    assert captured["url"].endswith("/api/v2/awards/CONT_AWD_N6883623F7BV0_9700_N0003920D0054_9700/")
    assert row["Award ID"] == "N6883623F7BV0"
    assert row["generated_internal_id"] == "CONT_AWD_N6883623F7BV0_9700_N0003920D0054_9700"
    assert row["Recipient Name"] == "LEIDOS, INC."
    assert row["Recipient UEI"] == "UE9QJD4KK1L6"
    assert row["Awarding Agency"] == "Department of Defense"
    assert row["Awarding Sub Agency"] == "Department of the Navy"
    assert row["NAICS"]["code"] == "541512"
    assert row["PSC"]["code"] == "DJ01"
    assert row["Award Amount"] == 4358.88
    assert row["agency_slug"] == "department-of-defense"


def test_fetch_award_detail_rejects_empty_id():
    connector = UsaSpendingConnector(entity="awards")
    with pytest.raises(usaspending.ConnectorError):
        connector.fetch_award_detail("   ")
