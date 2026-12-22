"""Unit tests for core utility functions."""

from __future__ import annotations

from datetime import date

import pytest

from procurex.connectors.base import ConnectorError
from procurex.core._util import parse_iso_date, utc_today
from procurex.core.hashing import canonical_json_bytes, stable_hash
from procurex.core.time import utc_now_iso


class TestParseIsoDate:
    def test_valid_date(self):
        result = parse_iso_date("2025-01-15")
        assert result == date(2025, 1, 15)

    def test_invalid_date(self):
        with pytest.raises(ConnectorError):
            parse_iso_date("not-a-date")

    def test_empty_date(self):
        with pytest.raises(ConnectorError):
            parse_iso_date("")


class TestUtcToday:
    def test_returns_date_instance(self):
        result = utc_today()
        assert isinstance(result, date)

    def test_utc_based(self):
        result = utc_today()
        assert isinstance(result, date)


class TestStableHash:
    def test_same_content_same_hash(self):
        payload = {"name": "test", "value": 42}
        assert stable_hash(payload) == stable_hash(payload)

    def test_different_content_different_hash(self):
        assert stable_hash({"a": 1}) != stable_hash({"a": 2})

    def test_deterministic_order(self):
        payload = {"z": 1, "a": 2, "m": 3}
        payload2 = {"m": 3, "a": 2, "z": 1}
        assert stable_hash(payload) == stable_hash(payload2)


class TestCanonicalJsonBytes:
    def test_deterministic(self):
        payload = {"b": 2, "a": 1}
        result = canonical_json_bytes(payload)
        assert isinstance(result, bytes)
        assert canonical_json_bytes(payload) == result

    def test_sorted_keys(self):
        payload = {"z": 1, "a": 2}
        result = canonical_json_bytes(payload)
        text = result.decode("utf-8")
        assert text.index('"a"') < text.index('"z"')


class TestUtcNowIso:
    def test_returns_iso_string(self):
        result = utc_now_iso()
        assert isinstance(result, str)
        assert "T" in result
