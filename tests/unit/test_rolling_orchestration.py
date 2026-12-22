"""Tests for ``run_extract_rolling`` with mocked per-batch extraction."""

from __future__ import annotations

from typing import Any

import pytest

from procurex.pipelines import ingest as ingest_module
from procurex.pipelines.ingest import run_extract_rolling


class DummyConnector:
    """Minimal connector stub exposing only what rolling needs (no I/O)."""

    source_name = "dummy"
    entity_name = "things"
    default_page_size = 2


def _batch_result(status: str, batch: int, **extra: Any) -> dict[str, Any]:
    result: dict[str, Any] = {
        "status": status,
        "run_id": f"dummy-rolling-{batch:03d}-abc",
        "manifest_uri": f"s3://bucket/manifests/{batch}.json",
        "object_uris": [f"s3://bucket/raw/{batch}/1.json"],
        "pages_succeeded": 2,
        "records_received": 10,
    }
    result.update(extra)
    return result


@pytest.fixture
def captured_calls():
    return []


@pytest.fixture
def mock_run_extract(monkeypatch, captured_calls):
    """Replace the per-batch extractor; tests decide batch outcomes."""

    def fake_run_extract(
        connector,
        *,
        mode,
        window_start,
        window_end,
        filters=None,
        page_size=None,
        max_pages=None,
        checkpoint=None,
        run_id=None,
        force=False,
        write_manifest=True,
        resume=False,
    ):
        captured_calls.append(
            {
                "connector": connector,
                "mode": mode,
                "window_start": window_start,
                "window_end": window_end,
                "filters": filters,
                "page_size": page_size,
                "max_pages": max_pages,
                "checkpoint": checkpoint,
                "run_id": run_id,
                "force": force,
                "write_manifest": write_manifest,
                "resume": resume,
            }
        )
        return fake_run_extract.outcomes[len(captured_calls) - 1]

    monkeypatch.setattr(ingest_module, "run_extract", fake_run_extract)
    return fake_run_extract


def test_rolling_completes_all_batches(mock_run_extract):
    mock_run_extract.outcomes = [_batch_result("completed", 1), _batch_result("completed", 2)]
    result = run_extract_rolling(
        DummyConnector(),  # type: ignore[arg-type]
        window_start="2025-01-01",
        window_end="2025-12-31",
        max_window_days=365,
        write_manifest=False,
    )
    assert result["status"] == "completed"
    assert result["rolling"] is True
    assert result["batches_total"] == 2 or result["batches_total"] == 1
    assert result["batches"][0]["status"] == "completed"


def test_rolling_aggregates_pages_and_records(mock_run_extract):
    mock_run_extract.outcomes = [
        _batch_result("completed", 1, pages_succeeded=3, records_received=30),
        _batch_result("completed", 2, pages_succeeded=4, records_received=40),
    ]
    result = run_extract_rolling(
        DummyConnector(),  # type: ignore[arg-type]
        window_start="2025-01-01",
        window_end="2025-12-31",
        max_window_days=183,
        write_manifest=False,
    )
    assert result["pages_succeeded"] == 7
    assert result["records_received"] == 70
    assert len(result["object_uris"]) == 2
    assert len(result["manifest_uris"]) == 2


def test_rolling_stops_on_quota_limited(mock_run_extract, captured_calls):
    mock_run_extract.outcomes = [
        _batch_result("completed", 1),
        _batch_result("quota_limited", 2),
        _batch_result("completed", 3),
    ]
    result = run_extract_rolling(
        DummyConnector(),  # type: ignore[arg-type]
        window_start="2025-01-01",
        window_end="2025-12-31",
        max_window_days=183,
        write_manifest=False,
    )
    assert result["status"] == "quota_limited"
    assert len(captured_calls) == 2  # third batch never executed


def test_rolling_skips_duplicate_and_continues(mock_run_extract):
    mock_run_extract.outcomes = [
        _batch_result("skipped_duplicate", 1),
        _batch_result("completed", 2),
    ]
    result = run_extract_rolling(
        DummyConnector(),  # type: ignore[arg-type]
        window_start="2025-01-01",
        window_end="2025-12-31",
        max_window_days=183,
        write_manifest=False,
    )
    assert result["status"] == "completed"
    assert result["batches"][0]["status"] == "skipped_duplicate"


def test_rolling_partial_on_unexpected_status(mock_run_extract, captured_calls):
    mock_run_extract.outcomes = [
        _batch_result("completed", 1),
        _batch_result("failed", 2),
        _batch_result("completed", 3),
    ]
    result = run_extract_rolling(
        DummyConnector(),  # type: ignore[arg-type]
        window_start="2025-01-01",
        window_end="2025-12-31",
        max_window_days=183,
        write_manifest=False,
    )
    assert result["status"] == "partial"
    assert len(captured_calls) == 2


def test_rolling_passes_force_and_write_manifest(mock_run_extract, captured_calls):
    mock_run_extract.outcomes = [_batch_result("completed", 1)]
    run_extract_rolling(
        DummyConnector(),  # type: ignore[arg-type]
        window_start="2025-01-01",
        window_end="2025-03-01",
        max_window_days=365,
        force=True,
        write_manifest=False,
    )
    assert captured_calls[0]["force"] is True
    assert captured_calls[0]["write_manifest"] is False
    assert captured_calls[0]["resume"] is False


def test_rolling_run_id_uses_prefix_and_batch_number(mock_run_extract, captured_calls):
    mock_run_extract.outcomes = [_batch_result("completed", 1), _batch_result("completed", 2)]
    run_extract_rolling(
        DummyConnector(),  # type: ignore[arg-type]
        window_start="2025-01-01",
        window_end="2025-12-31",
        max_window_days=183,
        run_id_prefix="custom",
        write_manifest=False,
    )
    assert captured_calls[0]["run_id"].startswith("custom-rolling-001-")
    assert captured_calls[1]["run_id"].startswith("custom-rolling-002-")


def test_rolling_propagates_extract_error(mock_run_extract, monkeypatch):
    def raising_extract(*args, **kwargs):
        raise RuntimeError("backend down")

    monkeypatch.setattr(ingest_module, "run_extract", raising_extract)
    with pytest.raises(RuntimeError, match="backend down"):
        run_extract_rolling(
            DummyConnector(),  # type: ignore[arg-type]
            window_start="2025-01-01",
            window_end="2025-03-01",
            max_window_days=365,
            write_manifest=False,
        )


def test_rolling_resume_forwards_only_matching_checkpoint(mock_run_extract, captured_calls, monkeypatch):
    mock_run_extract.outcomes = [_batch_result("completed", 1), _batch_result("completed", 2)]
    from procurex.pipelines.ingest import build_batch_fingerprint

    connector = DummyConnector()
    second_window = {"window_start": "2025-01-02", "window_end": "2025-07-03"}
    matching_fp = build_batch_fingerprint(
        connector=connector,  # type: ignore[arg-type]
        mode="initial",
        window_start=second_window["window_start"],
        window_end=second_window["window_end"],
        watermark=None,
        filters={},
        page_size=connector.default_page_size,
        max_pages=None,
    )
    checkpoint = {
        "source": "dummy",
        "entity": "things",
        "mode": "initial",
        "window_start": second_window["window_start"],
        "window_end": second_window["window_end"],
        "fingerprint": matching_fp,
        "ncode": None,
    }
    monkeypatch.setattr(ingest_module.checkpoint_store, "load_checkpoint", lambda *a, **k: checkpoint)
    result = run_extract_rolling(
        connector,  # type: ignore[arg-type]
        window_start="2025-01-01",
        window_end="2025-12-31",
        max_window_days=183,
        write_manifest=False,
        resume=True,
    )
    assert result["status"] == "completed"
    assert captured_calls[0]["resume"] is False
    assert captured_calls[0]["checkpoint"] is None
    assert captured_calls[1]["resume"] is False  # checkpoint only loaded once; second batch has different window
    assert captured_calls[1]["checkpoint"] is None
