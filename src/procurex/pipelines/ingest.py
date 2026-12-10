from __future__ import annotations

import logging
import uuid
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any, Literal

from procurex.connectors.base import BaseConnector
from procurex.core.hashing import stable_hash
from procurex.core.redaction import redact_mapping
from procurex.storage import checkpoints as checkpoint_store
from procurex.storage import manifests as manifest_store
from procurex.storage import s3

logger = logging.getLogger(__name__)

ExtractionMode = Literal["initial", "incremental"]


def _idempotency_key(
    *,
    connector: BaseConnector,
    mode: ExtractionMode,
    window_start: str | None,
    window_end: str | None,
    watermark: str | None,
    filters: Mapping[str, Any],
    page_size: int,
) -> str:
    spec = {
        "source": connector.source_name,
        "entity": connector.entity_name,
        "mode": mode,
        "window_start": window_start,
        "window_end": window_end,
        "watermark": watermark,
        "filters": dict(filters),
        "page_size": page_size,
    }
    return stable_hash(spec)


def run_extract(
    connector: BaseConnector,
    *,
    mode: ExtractionMode = "initial",
    window_start: str | None = None,
    window_end: str | None = None,
    watermark: str | None = None,
    filters: Mapping[str, Any] | None = None,
    page_size: int | None = None,
    checkpoint: Mapping[str, Any] | None = None,
    max_pages: int | None = None,
    run_id: str | None = None,
    force: bool = False,
    write_manifest: bool = True,
    resume: bool = False,
) -> dict[str, Any]:
    """Run one extraction and persist every raw page.

    The function orchestrates the full extraction lifecycle:

    1. Generates a unique ``run_id`` (or uses provided one for resume).
    2. Calls the connector's ``extract_initial`` or ``extract_incremental``
       method according to ``mode``.
    3. Persists every raw page returned by the connector through
       ``connector.persist_raw``.
    4. Writes checkpoint after each successful page and final checkpoint.
    5. Emits run metrics through ``connector.emit_run_metrics``.
    6. Writes run manifest and idempotency index (option A: skip on existing
       successful manifest for same request fingerprint unless ``force=True``).
    7. Returns a manifest dict containing the run metadata.

    ``mode="initial"`` requires ``window_start`` and ``window_end``.
    ``mode="incremental"`` requires ``watermark``.

    Args:
        connector: A concrete :class:`~procurex.connectors.base.BaseConnector` instance.
        mode: Either ``"initial"`` (full window) or ``"incremental"``.
        window_start: ISO-format start date (required for ``mode="initial"``).
        window_end: ISO-format end date (required for ``mode="initial"``).
        watermark: ISO-format watermark date (required for ``mode="incremental"``).
        filters: Optional free-form filters passed to the connector.
        page_size: Optional page size; defaults to connector default.
        checkpoint: Optional checkpoint from a previous run.
        max_pages: Optional hard limit on the number of pages to fetch.
        run_id: Optional run identifier for resume/replay control.
        force: When False, skip if successful manifest already exists for the same
            request fingerprint (idempotency option A). When True, execute anyway.
        write_manifest: Write manifest and idempotency index objects to S3.
        resume: When True and checkpoint not provided, load checkpoint from S3.

    Returns:
        A dict containing run metadata and object/manifest references.

    Raises:
        ValueError: If ``mode`` is invalid or required arguments are missing.
        ConnectorError: If the connector fails during extraction or persistence.
    """
    if mode not in ("initial", "incremental"):
        raise ValueError("mode must be 'initial' or 'incremental'")

    if mode == "initial" and (window_start is None or window_end is None):
        raise ValueError("window_start and window_end are required for initial extraction")
    if mode == "incremental" and watermark is None:
        raise ValueError("watermark is required for incremental extraction")

    effective_filters = dict(filters or {})
    effective_page_size = page_size if page_size is not None else connector.default_page_size
    fingerprint = _idempotency_key(
        connector=connector,
        mode=mode,
        window_start=window_start,
        window_end=window_end,
        watermark=watermark,
        filters=effective_filters,
        page_size=effective_page_size,
    )

    if checkpoint is None and resume:
        checkpoint = checkpoint_store.load_checkpoint(connector.source_name, connector.entity_name)
        if checkpoint is not None:
            compatible, reason = checkpoint_store.is_checkpoint_compatible(
                checkpoint,
                source=connector.source_name,
                entity=connector.entity_name,
                mode=mode,
                window_start=window_start,
                window_end=window_end,
                ncode=str(effective_filters.get("ncode")) if effective_filters.get("ncode") is not None else None,
                fingerprint=fingerprint,
            )
            if not compatible:
                raise ValueError(f"Checkpoint not compatible for resume: {reason}")

    if not force and write_manifest:
        existing = manifest_store.load_idempotency_index(connector.source_name, connector.entity_name, fingerprint)
        if existing and existing.get("status") == "completed":
            logger.info(
                "skip duplicate run (idempotent): source=%s entity=%s mode=%s fingerprint=%s manifest=%s",
                connector.source_name,
                connector.entity_name,
                mode,
                fingerprint,
                existing.get("manifest_uri"),
            )
            return {
                "run_id": existing.get("run_id"),
                "source": connector.source_name,
                "entity": connector.entity_name,
                "mode": mode,
                "status": "skipped_duplicate",
                "reason": "successful_manifest_exists",
                "fingerprint": fingerprint,
                "manifest_uri": existing.get("manifest_uri"),
                "object_uris": existing.get("object_uris", []),
                "checkpoint": existing.get("checkpoint", {}),
            }

    resolved_run_id = run_id or str((checkpoint or {}).get("run_id") or uuid.uuid4().hex)
    ingest_date = datetime.now(UTC).strftime("%Y-%m-%d")
    started_at = datetime.now(UTC).isoformat()

    try:
        if mode == "initial":
            assert window_start is not None and window_end is not None
            pages, checkpoint_state = connector.extract_initial(
                window_start=window_start,
                window_end=window_end,
                filters=effective_filters,
                page_size=effective_page_size,
                checkpoint=checkpoint,
                max_pages=max_pages,
            )
        else:
            assert watermark is not None
            pages, checkpoint_state = connector.extract_incremental(
                watermark=watermark,
                filters=effective_filters,
                page_size=effective_page_size,
                checkpoint=checkpoint,
                max_pages=max_pages,
            )

        object_uris: list[str] = []
        page_manifests: list[dict[str, Any]] = []
        records_received = 0

        for page in pages:
            metadata = {
                "run_id": resolved_run_id,
                "ingest_date": ingest_date,
                "entity": connector.entity_name,
                "page": page.page_index,
            }
            body = s3.dumps_json(page.payload)
            sha256 = s3.sha256_bytes(body)
            uri = connector.persist_raw(page.payload, metadata)
            object_uris.append(uri)
            records_received += page.record_count
            page_manifests.append(
                {
                    "page": page.page_index,
                    "object_uri": uri,
                    "sha256": sha256,
                    "byte_size": len(body),
                    "record_count": page.record_count,
                    "request_context": redact_mapping(page.request_context),
                }
            )

            # Per-page checkpoint for resumability.
            page_checkpoint = {
                **checkpoint_state,
                "run_id": resolved_run_id,
                "source": connector.source_name,
                "entity": connector.entity_name,
                "mode": mode,
                "last_successful_page": page.page_index,
                "records_received_so_far": records_received,
                "fingerprint": fingerprint,
            }
            connector.write_checkpoint(page_checkpoint)

        checkpoint_state = {
            **checkpoint_state,
            "run_id": resolved_run_id,
            "source": connector.source_name,
            "entity": connector.entity_name,
            "mode": mode,
            "fingerprint": fingerprint,
        }
        connector.write_checkpoint(checkpoint_state)

        finished_at = datetime.now(UTC).isoformat()
        manifest: dict[str, Any] = {
            "run_id": resolved_run_id,
            "source": connector.source_name,
            "entity": connector.entity_name,
            "mode": mode,
            "status": "completed",
            "started_at": started_at,
            "finished_at": finished_at,
            "ingest_date": ingest_date,
            "window_start": window_start,
            "window_end": window_end,
            "watermark": watermark,
            "filters": effective_filters,
            "page_size": effective_page_size,
            "max_pages": max_pages,
            "fingerprint": fingerprint,
            "pages_requested": len(pages),
            "pages_succeeded": len(object_uris),
            "records_received": records_received,
            "objects_written": len(object_uris),
            "object_uris": object_uris,
            "pages": page_manifests,
            "checkpoint": checkpoint_state,
        }

        manifest_uri = None
        if write_manifest:
            manifest_upload = manifest_store.write_manifest(
                connector.source_name, connector.entity_name, ingest_date, resolved_run_id, manifest
            )
            manifest_uri = str(manifest_upload["uri"])
            manifest["manifest_uri"] = manifest_uri
            manifest["manifest_sha256"] = manifest_upload["sha256"]

            idem_index = {
                "fingerprint": fingerprint,
                "status": "completed",
                "run_id": resolved_run_id,
                "source": connector.source_name,
                "entity": connector.entity_name,
                "mode": mode,
                "manifest_uri": manifest_uri,
                "manifest_key": manifest_upload["key"],
                "object_uris": object_uris,
                "checkpoint": checkpoint_state,
                "updated_at": finished_at,
            }
            manifest_store.write_idempotency_index(
                connector.source_name, connector.entity_name, fingerprint, idem_index
            )

        connector.emit_run_metrics(
            {
                "run_id": resolved_run_id,
                "source": connector.source_name,
                "entity": connector.entity_name,
                "mode": mode,
                "status": "completed",
                "started_at": started_at,
                "finished_at": finished_at,
                "pages_requested": len(pages),
                "pages_succeeded": len(object_uris),
                "records_received": records_received,
                "objects_written": len(object_uris),
                "manifest_uri": manifest_uri,
                "fingerprint": fingerprint,
            }
        )

        return manifest
    except Exception:
        # Catch broadly only to attach source/entity context to the log before
        # re-raising; the original exception (and its traceback) is preserved.
        logger.exception(
            "extraction failed for source=%s entity=%s",
            connector.source_name,
            connector.entity_name,
        )
        raise
