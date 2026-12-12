"""Tests for deterministic rolling batch splitting in the ingest pipeline."""

from __future__ import annotations

from itertools import pairwise

import pytest

from procurex.connectors.base import ConnectorError
from procurex.pipelines.ingest import split_window_into_batches


def test_split_covers_inclusive_window_without_gaps():
    batches = split_window_into_batches(
        "2025-01-01", "2025-12-31", max_window_days=90
    )
    assert batches[0]["window_start"] == "2025-01-01"
    assert batches[-1]["window_end"] == "2025-12-31"
    for previous, current in pairwise(batches):
        assert current["batch"] == previous["batch"] + 1
        assert current["window_start"] == _next_day(previous["window_end"])
    assert sum(batch["inclusive_days"] for batch in batches) == 365


def test_split_single_batch_when_window_fits():
    batches = split_window_into_batches(
        "2025-01-01", "2025-03-01", max_window_days=365
    )
    assert len(batches) == 1
    assert batches[0]["inclusive_days"] == 60


def test_split_rejects_inverted_window():
    with pytest.raises(ValueError):
        split_window_into_batches("2025-02-01", "2025-01-01", max_window_days=90)


def test_split_rejects_invalid_date():
    with pytest.raises(ConnectorError):
        split_window_into_batches("2025-13-01", "2025-12-31", max_window_days=90)


def _next_day(value: str) -> str:
    from datetime import date, timedelta

    return (date.fromisoformat(value) + timedelta(days=1)).isoformat()
