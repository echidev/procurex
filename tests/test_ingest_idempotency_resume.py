from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from procurex.connectors.base import RawPage
from procurex.pipelines.ingest import run_extract


class DummyConnector:
    source_name = "sam_gov"
    entity_name = "opportunities"
    default_page_size = 2

    def __init__(self) -> None:
        self.checkpoints: list[dict[str, Any]] = []
        self.metrics: list[dict[str, Any]] = []
        self.persisted: list[dict[str, Any]] = []
        self.last_checkpoint_arg: dict[str, Any] | None = None

    def extract_initial(self, *, window_start, window_end, filters, page_size, checkpoint=None, max_pages=None):
        self.last_checkpoint_arg = dict(checkpoint) if checkpoint else None
        pages = [RawPage(entity=self.entity_name, page_index=0, request_context={"params": {"ncode": filters.get("ncode")}}, payload={"ok": True}, record_count=1)]
        return pages, {"last_offset": 1, "next_offset": 1, "window_start": window_start, "window_end": window_end, "ncode": filters.get("ncode")}

    def extract_incremental(self, **kwargs):
        raise AssertionError("not used")

    def persist_raw(self, response: Mapping[str, Any], metadata: Mapping[str, Any]) -> str:
        self.persisted.append({"response": dict(response), "metadata": dict(metadata)})
        return f"s3://bucket/raw/{metadata['page']}.json"

    def write_checkpoint(self, state: Mapping[str, Any]) -> None:
        self.checkpoints.append(dict(state))

    def emit_run_metrics(self, metrics: Mapping[str, Any]) -> None:
        self.metrics.append(dict(metrics))


def test_skip_duplicate_when_idempotency_index_completed(monkeypatch):
    connector = DummyConnector()
    calls = {"uploads": 0}

    def fake_load_idempotency_index(source, entity, fingerprint):
        return {
            "status": "completed",
            "run_id": "old-run",
            "manifest_uri": "s3://bucket/manifests/old.json",
            "object_uris": ["s3://bucket/raw/0.json"],
            "checkpoint": {"next_offset": 1},
        }

    monkeypatch.setattr("procurex.pipelines.ingest.manifest_store.load_idempotency_index", fake_load_idempotency_index)
    monkeypatch.setattr("procurex.pipelines.ingest.s3.upload_json_with_hash", lambda *a, **k: calls.__setitem__("uploads", calls["uploads"] + 1))

    result = run_extract(
        connector,
        mode="initial",
        window_start="2025-01-01",
        window_end="2025-01-31",
        filters={"ncode": "541512"},
        page_size=100,
        write_manifest=True,
        force=False,
    )
    assert result["status"] == "skipped_duplicate"
    assert result["run_id"] == "old-run"
    assert connector.persisted == []
    assert calls["uploads"] == 0


def test_resume_autoloads_checkpoint(monkeypatch):
    connector = DummyConnector()

    def fake_load_checkpoint(source, entity):
        return {
            "source": source,
            "entity": entity,
            "mode": "initial",
            "window_start": "2025-01-01",
            "window_end": "2025-01-31",
            "ncode": "541512",
            "next_offset": 100,
        }

    monkeypatch.setattr("procurex.pipelines.ingest.checkpoint_store.load_checkpoint", fake_load_checkpoint)
    monkeypatch.setattr("procurex.pipelines.ingest.manifest_store.load_idempotency_index", lambda *a, **k: None)
    monkeypatch.setattr("procurex.pipelines.ingest.manifest_store.write_manifest", lambda *a, **k: {"uri": "s3://b/m.json", "sha256": "x", "key": "m.json"})
    monkeypatch.setattr("procurex.pipelines.ingest.s3.upload_json_with_hash", lambda *a, **k: {"uri": "s3://b/m.json", "sha256": "x", "key": "m.json"})
    monkeypatch.setattr("procurex.pipelines.ingest.manifest_store.write_idempotency_index", lambda *a, **k: "s3://b/i.json")

    result = run_extract(
        connector,
        mode="initial",
        window_start="2025-01-01",
        window_end="2025-01-31",
        filters={"ncode": "541512"},
        page_size=100,
        write_manifest=True,
        resume=True,
        force=True,
    )
    assert result["status"] == "completed"
    assert connector.last_checkpoint_arg is not None
    assert connector.last_checkpoint_arg["next_offset"] == 100


def test_resume_rejects_empty_checkpoint(monkeypatch):
    connector = DummyConnector()
    monkeypatch.setattr("procurex.pipelines.ingest.checkpoint_store.load_checkpoint", lambda source, entity: {})

    import pytest

    with pytest.raises(ValueError, match="empty checkpoint"):
        run_extract(
            connector,
            mode="initial",
            window_start="2025-01-01",
            window_end="2025-01-31",
            filters={"ncode": "541512"},
            page_size=100,
            write_manifest=True,
            resume=True,
        )
