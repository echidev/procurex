"""Tests for the ingest orchestration layer."""

from collections.abc import Mapping
from typing import Any

from procurex.connectors.base import RawPage
from procurex.pipelines.ingest import run_extract


class DummyConnector:
    """Minimal connector stub used to exercise ``run_extract`` in isolation."""

    source_name = "dummy"
    entity_name = "things"
    default_page_size = 2

    def __init__(self) -> None:
        """Initialise the dummy connector with empty capture lists."""
        self.persisted: list[tuple[dict[str, Any], dict[str, Any]]] = []
        self.checkpoints: list[dict[str, Any]] = []
        self.metrics: list[dict[str, Any]] = []

    def extract_initial(
        self,
        *,
        window_start: str,
        window_end: str,
        filters: Mapping[str, Any],
        page_size: int,
        checkpoint: Mapping[str, Any] | None = None,
        max_pages: int | None = None,
    ) -> tuple[list[RawPage], dict[str, Any]]:
        """Return two fixed raw pages (one and two records respectively)."""
        pages = [
            RawPage(
                entity="things",
                page_index=0,
                request_context={"params": {"postedFrom": "01/01/2025", "postedTo": "12/31/2025"}},
                payload={"results": [{"id": 1}]},
                record_count=1,
            ),
            RawPage(
                entity="things",
                page_index=1,
                request_context={"params": {"postedFrom": "01/01/2025", "postedTo": "12/31/2025"}},
                payload={"results": [{"id": 2}, {"id": 3}]},
                record_count=2,
            ),
        ]
        return pages, {"last_page": 1, "records_seen": 3}

    def extract_incremental(
        self,
        *,
        watermark: str,
        filters: Mapping[str, Any],
        page_size: int,
        checkpoint: Mapping[str, Any] | None = None,
        max_pages: int | None = None,
    ) -> tuple[list[RawPage], dict[str, Any]]:
        """Not used by the initial-mode test; always raises."""
        raise AssertionError("incremental not used in this test")

    def persist_raw(
        self, response: Mapping[str, Any], metadata: Mapping[str, Any]
    ) -> str:
        """Record the persisted page and return a fake S3 URI."""
        self.persisted.append((dict(response), dict(metadata)))
        return f"s3://bucket/{metadata['run_id']}/{metadata['page']}.json"

    def write_checkpoint(self, state: Mapping[str, Any]) -> None:
        """Record the checkpoint state."""
        self.checkpoints.append(dict(state))

    def emit_run_metrics(self, metrics: Mapping[str, Any]) -> None:
        """Record the emitted metrics."""
        self.metrics.append(dict(metrics))


def test_run_extract_initial():
    """``run_extract`` should persist all pages and return a completed manifest."""
    connector = DummyConnector()
    result = run_extract(
        connector,  # type: ignore[arg-type]
        mode="initial",
        window_start="2025-01-01",
        window_end="2025-12-31",
        filters={},
        page_size=2,
        write_manifest=False,
    )
    assert result["status"] == "completed"
    assert result["pages_requested"] == 2
    assert result["pages_succeeded"] == 2
    assert result["records_received"] == 3
    assert len(connector.persisted) == 2
    assert len(connector.checkpoints) >= 1
    assert len(connector.metrics) == 1
    assert result["checkpoint"]["last_page"] == 1


def test_run_extract_requires_window():
    """``run_extract`` must reject an initial run without a window."""
    connector = DummyConnector()
    try:
        run_extract(connector, mode="initial", write_manifest=False)  # type: ignore[arg-type]
    except ValueError as exc:
        assert "window_start" in str(exc) or "window_end" in str(exc)
    else:
        raise AssertionError("expected ValueError")
