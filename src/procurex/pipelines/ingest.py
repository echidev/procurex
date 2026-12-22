from __future__ import annotations

import inspect
import logging
import sys
import uuid
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

from procurex.connectors.base import BaseConnector, RawPage
from procurex.core._util import parse_iso_date
from procurex.core.hashing import stable_hash
from procurex.core.redaction import redact_mapping
from procurex.storage import checkpoints as checkpoint_store
from procurex.storage import manifests as manifest_store
from procurex.storage import s3

logger = logging.getLogger(__name__)

ExtractionMode = Literal["initial", "incremental"]


def _progress(msg: str) -> None:
    print(msg, file=sys.stderr, flush=True)


def _normalize_filters(filters: Mapping[str, Any]) -> dict[str, Any]:
    normalized: dict[str, Any] = {}
    for key in sorted(filters.keys()):
        value = filters[key]
        if value is None:
            continue
        if key == "ncode":
            value = str(value).strip()
        normalized[str(key)] = value
    return normalized


def _build_canonical_request(
    *,
    connector: BaseConnector,
    mode: ExtractionMode,
    window_start: str | None,
    window_end: str | None,
    watermark: str | None,
    filters: Mapping[str, Any],
    page_size: int,
    max_pages: int | None,
) -> dict[str, Any]:
    return {
        "source": connector.source_name,
        "entity": connector.entity_name,
        "mode": mode,
        "window_start": window_start,
        "window_end": window_end,
        "watermark": watermark,
        "filters": _normalize_filters(filters),
        "page_size": int(page_size),
        "max_pages": max_pages,
    }


def _idempotency_key(canonical_request: Mapping[str, Any]) -> str:
    return stable_hash(canonical_request)


def _manifest_key_for(run_date: str, connector: BaseConnector, run_id: str) -> str:
    return manifest_store.manifest_key(connector.source_name, connector.entity_name, run_date, run_id)


def _now_iso() -> str:
    return datetime.now(UTC).isoformat()


def _today() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%d")


def _page_key(connector: BaseConnector, ingest_date: str, run_id: str, page_index: Any) -> str:
    return (
        f"raw/source={connector.source_name}/entity={connector.entity_name}/"
        f"ingest_date={ingest_date}/run_id={run_id}/page={page_index}.json"
    )


def _quarantine_key(connector: BaseConnector, ingest_date: str, run_id: str, page_index: Any) -> str:
    return (
        f"quarantine/source={connector.source_name}/entity={connector.entity_name}/"
        f"ingest_date={ingest_date}/run_id={run_id}/page={page_index}.json"
    )


def _load_manifest_for_resume(connector: BaseConnector, checkpoint: Mapping[str, Any]) -> dict[str, Any] | None:
    manifest_key = checkpoint.get("manifest_key")
    if manifest_key:
        return manifest_store.load_manifest_by_key(str(manifest_key))
    run_id = checkpoint.get("run_id")
    ingest_date = checkpoint.get("ingest_date")
    if run_id and ingest_date:
        return manifest_store.load_manifest(connector.source_name, connector.entity_name, str(ingest_date), str(run_id))
    return None


def _validate_resume_manifest(manifest: Mapping[str, Any], *, fingerprint: str, run_id: str) -> None:
    if str(manifest.get("fingerprint")) != fingerprint:
        raise ValueError("Manifest fingerprint mismatch for resume")
    if str(manifest.get("run_id")) != run_id:
        raise ValueError("Manifest run_id mismatch for resume")
    status = str(manifest.get("status"))
    if status not in {"running", "completed", "truncated", "rate_limited", "quota_limited", "failed"}:
        raise ValueError(f"Manifest status not resumable: {status}")


def _accepts_on_page(method: Any) -> bool:
    """Return whether an extractor method accepts ``on_page`` callback."""
    try:
        return "on_page" in inspect.signature(method).parameters
    except (TypeError, ValueError):
        return False


def split_window_into_batches(
    window_start: str,
    window_end: str,
    *,
    max_window_days: int,
) -> list[dict[str, Any]]:
    """Split an inclusive date window into API-safe batches.

    ``max_window_days`` is the maximum number of calendar days a batch may
    contain, counting both endpoints. SAM.gov rejects a ``postedFrom``/
    ``postedTo`` pair whose inclusive span exceeds one year, so batches are
    formed with at most ``max_window_days`` inclusive days.

    Args:
        window_start: ISO-format start date (``YYYY-MM-DD``), inclusive.
        window_end: ISO-format end date (``YYYY-MM-DD``), inclusive.
        max_window_days: Maximum inclusive days per batch; must be positive.

    Returns:
        A list of batch dicts with ``batch``, ``window_start``,
        ``window_end`` and ``inclusive_days`` keys. Batches are contiguous and
        cover the whole input window without gaps or overlaps.

    Raises:
        ValueError: If ``max_window_days`` is not positive or the window is
            inverted.
        ConnectorError: If either date is invalid.
    """
    if max_window_days <= 0:
        raise ValueError("max_window_days must be > 0")
    start = parse_iso_date(window_start)
    end = parse_iso_date(window_end)
    if start > end:
        raise ValueError("window_start must be <= window_end")

    batches: list[dict[str, Any]] = []
    cursor = start
    batch_no = 1
    while cursor <= end:
        batch_end = min(cursor + timedelta(days=max_window_days - 1), end)
        batches.append(
            {
                "batch": batch_no,
                "window_start": cursor.isoformat(),
                "window_end": batch_end.isoformat(),
                "inclusive_days": (batch_end - cursor).days + 1,
            }
        )
        cursor = batch_end + timedelta(days=1)
        batch_no += 1
    return batches


def build_batch_fingerprint(
    *,
    connector: BaseConnector,
    mode: ExtractionMode,
    window_start: str,
    window_end: str,
    watermark: str | None,
    filters: Mapping[str, Any],
    page_size: int,
    max_pages: int | None,
) -> str:
    """Return deterministic fingerprint for one rolling batch."""
    return _idempotency_key(
        _build_canonical_request(
            connector=connector,
            mode=mode,
            window_start=window_start,
            window_end=window_end,
            watermark=watermark,
            filters=filters,
            page_size=page_size,
            max_pages=max_pages,
        )
    )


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
    """Run one extraction and persist raw pages to S3.

    Idempotency model (option A, raw-only):
    - same canonical request fingerprint + completed manifest => skipped_duplicate
      (unless force=True)
    - resume uses existing run_id/manifest/checkpoint and skips pages already
      recorded in manifest ledger (no reupload)

    The function orchestrates:
    1. canonical request/fingerprint
    2. skip check via completed idempotency index
    3. checkpoint/manifest resume load
    4. connector extraction (initial/incremental)
    5. raw upload per page with SHA-256 ledger
    6. per-page checkpoint + running manifest updates
    7. final completed manifest + idempotency index
    """
    if mode not in ("initial", "incremental"):
        raise ValueError("mode must be 'initial' or 'incremental'")

    if mode == "initial" and (window_start is None or window_end is None):
        raise ValueError("window_start and window_end are required for initial extraction")
    _progress(f"[START] ingest source={connector.source_name} entity={connector.entity_name} mode={mode} force={force} resume={resume} write_manifest={write_manifest}")

    effective_filters = _normalize_filters(dict(filters or {}))
    effective_page_size = int(page_size if page_size is not None else connector.default_page_size)
    canonical_request = _build_canonical_request(
        connector=connector,
        mode=mode,
        window_start=window_start,
        window_end=window_end,
        watermark=watermark,
        filters=effective_filters,
        page_size=effective_page_size,
        max_pages=max_pages,
    )
    fingerprint = _idempotency_key(canonical_request)

    if checkpoint is None and resume:
        checkpoint = checkpoint_store.load_checkpoint(connector.source_name, connector.entity_name)
        if checkpoint is not None:
            if not checkpoint:
                raise ValueError(
                    f"Checkpoint for {connector.source_name}/{connector.entity_name} is empty; "
                    "cannot resume from an empty checkpoint"
                )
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
            if not watermark and checkpoint.get("watermark"):
                watermark = str(checkpoint.get("watermark"))
                canonical_request = _build_canonical_request(
                    connector=connector,
                    mode=mode,
                    window_start=window_start,
                    window_end=window_end,
                    watermark=watermark,
                    filters=effective_filters,
                    page_size=effective_page_size,
                    max_pages=max_pages,
                )
                fingerprint = _idempotency_key(canonical_request)

    if mode == "incremental" and watermark is None:
        if checkpoint and checkpoint.get("watermark"):
            watermark = str(checkpoint.get("watermark"))
        elif checkpoint and checkpoint.get("window_end"):
            watermark = str(checkpoint.get("window_end"))
        else:
            raise ValueError("watermark is required for incremental extraction")
        canonical_request = _build_canonical_request(
            connector=connector,
            mode=mode,
            window_start=window_start,
            window_end=window_end,
            watermark=watermark,
            filters=effective_filters,
            page_size=effective_page_size,
            max_pages=max_pages,
        )
        fingerprint = _idempotency_key(canonical_request)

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
            _progress(f"[SKIP] duplicate fingerprint={fingerprint} run_id={existing.get('run_id')}")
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
    ingest_date = str((checkpoint or {}).get("ingest_date") or _today())
    started_at = _now_iso()
    _progress(f"[INFO] run_id={resolved_run_id} ingest_date={ingest_date} fingerprint={fingerprint}")

    existing_manifest: dict[str, Any] | None = None
    if write_manifest and checkpoint is not None:
        existing_manifest = _load_manifest_for_resume(connector, checkpoint)
        if existing_manifest is not None:
            _validate_resume_manifest(existing_manifest, fingerprint=fingerprint, run_id=resolved_run_id)
            ingest_date = str(existing_manifest.get("ingest_date") or ingest_date)
            started_at = str(existing_manifest.get("started_at") or started_at)

    manifest: dict[str, Any] = {
        "run_id": resolved_run_id,
        "source": connector.source_name,
        "entity": connector.entity_name,
        "mode": mode,
        "status": "running",
        "started_at": started_at,
        "finished_at": None,
        "ingest_date": ingest_date,
        "window_start": window_start,
        "window_end": window_end,
        "watermark": watermark,
        "filters": effective_filters,
        "canonical_request": canonical_request,
        "page_size": effective_page_size,
        "max_pages": max_pages,
        "fingerprint": fingerprint,
        "pages_requested": 0,
        "pages_succeeded": 0,
        "records_received": 0,
        "objects_written": 0,
        "object_uris": [],
        "pages": list((existing_manifest or {}).get("pages", [])),
        "checkpoint": dict(checkpoint or {}),
        "force": bool(force),
    }
    manifest_key = _manifest_key_for(ingest_date, connector, resolved_run_id)
    manifest_uri: str | None = None
    if write_manifest:
        manifest_upload = s3.upload_json_with_hash(manifest_key, manifest)
        manifest_uri = str(manifest_upload["uri"])
        manifest["manifest_key"] = manifest_key
        manifest["manifest_uri"] = manifest_uri

    try:
        _progress(
            f"[RUN] extract mode={mode} window_start={window_start} window_end={window_end} "
            f"watermark={watermark} page_size={effective_page_size} max_pages={max_pages}"
        )

        known_pages = {int(p.get("page")): p for p in manifest.get("pages", []) if "page" in p}
        object_uris = [str(p["object_uri"]) for p in manifest.get("pages", []) if p.get("object_uri")]
        records_received = int(sum(int(p.get("record_count", 0)) for p in manifest.get("pages", [])))
        bytes_written = int(sum(int(p.get("byte_size", 0)) for p in manifest.get("pages", [])))
        manifest.setdefault("bytes_written", bytes_written)
        manifest.setdefault("records_accepted", records_received)
        manifest.setdefault("records_quarantined", int(manifest.get("records_quarantined", 0)))
        manifest.setdefault("pages_quarantined", int(manifest.get("pages_quarantined", 0)))
        manifest.setdefault("requested_from", window_start)
        manifest.setdefault("requested_to", window_end)
        manifest.setdefault("query_filter_hash", stable_hash(effective_filters))
        manifest.setdefault("observed_at", started_at)

        def _persist_page(page: RawPage, page_checkpoint_state: Mapping[str, Any]) -> None:
            nonlocal manifest_uri, records_received, bytes_written
            page_index = int(page.page_index)
            existing_page = known_pages.get(page_index)
            is_quarantine = bool(page.parse_error)
            body = (
                page.raw_bytes
                if is_quarantine and page.raw_bytes is not None
                else s3.dumps_json(page.payload)
            )
            sha256 = s3.sha256_bytes(body)
            key = _quarantine_key(connector, ingest_date, resolved_run_id, page_index) if is_quarantine else _page_key(
                connector, ingest_date, resolved_run_id, page_index
            )

            reused = False
            if existing_page and existing_page.get("sha256") == sha256 and str(existing_page.get("page")) == str(page_index):
                uri = str(existing_page.get("object_uri") or "")
                reused = True
            elif is_quarantine:
                uri = s3.upload_bytes(key, body, content_type="application/json")
            else:
                uri = connector.persist_raw(
                    page.payload,
                    {
                        "run_id": resolved_run_id,
                        "ingest_date": ingest_date,
                        "entity": connector.entity_name,
                        "page": page_index,
                    },
                )

            if not reused:
                page_entry = {
                    "page": page_index,
                    "object_uri": uri,
                    "object_key": key,
                    "sha256": sha256,
                    "byte_size": len(body),
                    "record_count": page.record_count,
                    "request_context": redact_mapping(page.request_context),
                    "uploaded_at": _now_iso(),
                }
                if is_quarantine:
                    page_entry["quarantined"] = True
                    page_entry["parse_error"] = page.parse_error
                    manifest["pages_quarantined"] = int(manifest.get("pages_quarantined", 0)) + 1
                manifest.setdefault("pages", []).append(page_entry)
                known_pages[page_index] = page_entry
                object_uris.append(uri)
                records_received += page.record_count
                bytes_written += len(body)
                if is_quarantine:
                    manifest["records_quarantined"] = int(manifest.get("records_quarantined", 0)) + page.record_count
                else:
                    manifest["records_accepted"] = int(manifest.get("records_accepted", 0)) + page.record_count

            page_checkpoint = {
                **dict(page_checkpoint_state),
                "run_id": resolved_run_id,
                "source": connector.source_name,
                "entity": connector.entity_name,
                "mode": mode,
                "ingest_date": ingest_date,
                "fingerprint": fingerprint,
                "canonical_request": canonical_request,
                "manifest_key": manifest_key,
                "last_successful_page": page_index,
                "next_offset": dict(page_checkpoint_state).get("next_offset", dict(page_checkpoint_state).get("last_offset")),
                "next_page": dict(page_checkpoint_state).get("next_page"),
                "records_received_so_far": records_received,
            }
            connector.write_checkpoint(page_checkpoint)

            manifest["checkpoint"] = page_checkpoint
            manifest["pages_requested"] = len(manifest.get("pages", []))
            manifest["pages_succeeded"] = len(object_uris)
            manifest["records_received"] = records_received
            manifest["objects_written"] = len(object_uris)
            manifest["bytes_written"] = bytes_written
            manifest["object_uris"] = object_uris
            if write_manifest:
                manifest_upload = s3.upload_json_with_hash(manifest_key, manifest)
                manifest_uri = str(manifest_upload["uri"])
                manifest["manifest_uri"] = manifest_uri
            _progress(
                f"[DONE] page offset={page_index} uri={uri} records={page.record_count} "
                f"reused={reused} quarantined={is_quarantine}"
            )

        extract_kwargs: dict[str, Any] = {
            "filters": effective_filters,
            "page_size": effective_page_size,
            "checkpoint": checkpoint,
            "max_pages": max_pages,
        }
        if mode == "initial":
            assert window_start is not None and window_end is not None
            extract_kwargs.update({"window_start": window_start, "window_end": window_end})
            extract_fn: Any = connector.extract_initial
            if _accepts_on_page(extract_fn):
                extract_kwargs["on_page"] = _persist_page
            pages, checkpoint_state = extract_fn(**extract_kwargs)
        else:
            assert watermark is not None
            extract_kwargs.update({"watermark": watermark})
            extract_fn = connector.extract_incremental
            if _accepts_on_page(extract_fn):
                extract_kwargs["on_page"] = _persist_page
            pages, checkpoint_state = extract_fn(**extract_kwargs)

        _progress(f"[DONE] extract pages={len(pages)}")

        # Legacy fallback for connectors that do not support on_page callbacks.
        if not _accepts_on_page(extract_fn):
            for i, page in enumerate(pages, start=1):
                _progress(f"[RUN] page {i}/{len(pages)} offset={int(page.page_index)}")
                _persist_page(page, checkpoint_state)

        stop_reason = str(checkpoint_state.get("stop_reason") or "") if checkpoint_state else ""
        if stop_reason == "quota_budget_reached":
            manifest["status"] = "quota_limited"
            manifest["finished_at"] = _now_iso()
            manifest["reason"] = stop_reason
            manifest["checkpoint"] = checkpoint_state
            manifest["pages_requested"] = len(manifest.get("pages", []))
            manifest["pages_succeeded"] = len(object_uris)
            manifest["records_received"] = records_received
            manifest["objects_written"] = len(object_uris)
            manifest["object_uris"] = object_uris
            if write_manifest:
                manifest_upload = manifest_store.write_manifest(
                    connector.source_name, connector.entity_name, ingest_date, resolved_run_id, manifest
                )
                manifest_uri = str(manifest_upload["uri"])
                manifest["manifest_uri"] = manifest_uri
                manifest["manifest_key"] = manifest_upload["key"]
                manifest["manifest_sha256"] = manifest_upload["sha256"]
            connector.emit_run_metrics({
                "run_id": resolved_run_id,
                "source": connector.source_name,
                "entity": connector.entity_name,
                "mode": mode,
                "status": "quota_limited",
                "started_at": started_at,
                "finished_at": manifest["finished_at"],
                "pages_requested": len(manifest.get("pages", [])),
                "pages_succeeded": len(object_uris),
                "records_received": records_received,
                "objects_written": len(object_uris),
                "manifest_uri": manifest_uri,
                "fingerprint": fingerprint,
                "reason": stop_reason,
            })
            _progress(f"[STOP] quota_budget_reached run_id={resolved_run_id}")
            return manifest

        final_checkpoint = {
            **checkpoint_state,
            "run_id": resolved_run_id,
            "source": connector.source_name,
            "entity": connector.entity_name,
            "mode": mode,
            "ingest_date": ingest_date,
            "fingerprint": fingerprint,
            "canonical_request": canonical_request,
            "manifest_key": manifest_key,
        }
        connector.write_checkpoint(final_checkpoint)

        checkpoint_status = str(checkpoint_state.get("status") or "")
        if checkpoint_status == "truncated":
            logger.warning(
                "extraction truncated by max_pages: source=%s entity=%s run_id=%s stop_reason=%s",
                connector.source_name,
                connector.entity_name,
                resolved_run_id,
                checkpoint_state.get("stop_reason"),
            )

        manifest["status"] = checkpoint_status or "completed"
        manifest["finished_at"] = _now_iso()
        manifest["checkpoint"] = final_checkpoint
        manifest["pages_requested"] = len(manifest.get("pages", []))
        manifest["pages_succeeded"] = len(manifest.get("object_uris", []))
        manifest["objects_written"] = len(manifest.get("object_uris", []))
        _progress(f"[DONE] ingest status={manifest['status']} pages={manifest['pages_succeeded']} records={manifest['records_received']} manifest_uri={manifest_uri}")

        if write_manifest:
            manifest_upload = manifest_store.write_manifest(
                connector.source_name, connector.entity_name, ingest_date, resolved_run_id, manifest
            )
            manifest_uri = str(manifest_upload["uri"])
            manifest["manifest_uri"] = manifest_uri
            manifest["manifest_key"] = manifest_upload["key"]
            manifest["manifest_sha256"] = manifest_upload["sha256"]

            # Only write idempotency index when extraction completed fully.
            # Truncated/partial runs should not be treated as idempotent duplicates.
            if manifest["status"] == "completed":
                idem_index = {
                    "fingerprint": fingerprint,
                    "status": "completed",
                    "run_id": resolved_run_id,
                    "source": connector.source_name,
                    "entity": connector.entity_name,
                    "mode": mode,
                    "manifest_uri": manifest_uri,
                    "manifest_key": manifest_upload["key"],
                    "object_uris": manifest.get("object_uris", []),
                    "checkpoint": final_checkpoint,
                    "canonical_request": canonical_request,
                    "updated_at": manifest["finished_at"],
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
                "status": manifest["status"],
                "started_at": started_at,
                "finished_at": manifest["finished_at"],
                "pages_requested": manifest["pages_requested"],
                "pages_succeeded": manifest["pages_succeeded"],
                "records_received": manifest["records_received"],
                "objects_written": manifest["objects_written"],
                "manifest_uri": manifest_uri,
                "fingerprint": fingerprint,
            }
        )
        return manifest
    except Exception:
        manifest["status"] = "failed"
        manifest["finished_at"] = _now_iso()
        if write_manifest:
            try:
                s3.upload_json_with_hash(manifest_key, manifest)
            except Exception:
                logger.exception("failed to persist failed manifest state")
        logger.exception(
            "extraction failed for source=%s entity=%s",
            connector.source_name,
            connector.entity_name,
        )
        raise


def run_extract_rolling(
    connector: BaseConnector,
    *,
    window_start: str,
    window_end: str,
    max_window_days: int,
    filters: Mapping[str, Any] | None = None,
    page_size: int | None = None,
    max_pages: int | None = None,
    force: bool = False,
    write_manifest: bool = True,
    run_id_prefix: str | None = None,
    resume: bool = False,
) -> dict[str, Any]:
    """Run initial extraction over a broad window as deterministic 365-day batches.

    Each batch has its own manifest and idempotency fingerprint. Completed
    batches are automatically skipped by run_extract unless force=True.

    When ``resume`` is true, a compatible per-source checkpoint is forwarded
    only to the matching batch. Incompatible checkpoints are ignored so other
    completed batches remain skippable.
    """
    effective_filters = _normalize_filters(dict(filters or {}))
    effective_page_size = int(page_size if page_size is not None else connector.default_page_size)
    batches = split_window_into_batches(
        window_start,
        window_end,
        max_window_days=max_window_days,
    )

    results: list[dict[str, Any]] = []
    object_uris: list[str] = []
    manifest_uris: list[str] = []
    pages_succeeded = 0
    records_received = 0
    status = "completed"

    shared_checkpoint = checkpoint_store.load_checkpoint(connector.source_name, connector.entity_name) if (resume and not force) else None

    for batch in batches:
        fingerprint = build_batch_fingerprint(
            connector=connector,
            mode="initial",
            window_start=str(batch["window_start"]),
            window_end=str(batch["window_end"]),
            watermark=None,
            filters=effective_filters,
            page_size=effective_page_size,
            max_pages=max_pages,
        )
        prefix = run_id_prefix or connector.source_name
        run_id = f"{prefix}-rolling-{batch['batch']:03d}-{fingerprint[:12]}"
        batch_checkpoint = None
        batch_resume = False
        if resume and not force and shared_checkpoint is not None:
            compatible, _ = checkpoint_store.is_checkpoint_compatible(
                shared_checkpoint,
                source=connector.source_name,
                entity=connector.entity_name,
                mode="initial",
                window_start=str(batch["window_start"]),
                window_end=str(batch["window_end"]),
                ncode=str(effective_filters.get("ncode")) if effective_filters.get("ncode") is not None else None,
                fingerprint=fingerprint,
            )
            if compatible:
                batch_checkpoint = shared_checkpoint
                batch_resume = True
        _progress(
            f"[RUN] rolling batch={batch['batch']}/{len(batches)} "
            f"window={batch['window_start']}..{batch['window_end']} run_id={run_id} resume={batch_resume}"
        )
        result = run_extract(
            connector,
            mode="initial",
            window_start=str(batch["window_start"]),
            window_end=str(batch["window_end"]),
            filters=effective_filters,
            page_size=effective_page_size,
            max_pages=max_pages,
            checkpoint=batch_checkpoint,
            run_id=run_id,
            force=force,
            write_manifest=write_manifest,
            resume=batch_resume,
        )
        batch_status = str(result.get("status") or "")
        result_entry = {
            "batch": batch["batch"],
            "window_start": batch["window_start"],
            "window_end": batch["window_end"],
            "fingerprint": fingerprint,
            "status": batch_status,
            "run_id": result.get("run_id"),
            "manifest_uri": result.get("manifest_uri"),
            "object_uris": result.get("object_uris", []),
            "pages_succeeded": result.get("pages_succeeded", 0),
            "records_received": result.get("records_received", 0),
        }
        results.append(result_entry)
        object_uris.extend(str(uri) for uri in result.get("object_uris", []))
        if result.get("manifest_uri"):
            manifest_uris.append(str(result.get("manifest_uri")))
        pages_succeeded += int(result.get("pages_succeeded", 0) or 0)
        records_received += int(result.get("records_received", 0) or 0)

        if batch_status == "quota_limited":
            status = "quota_limited"
            _progress(f"[STOP] rolling quota_limited batch={batch['batch']}")
            break
        if batch_status not in {"completed", "skipped_duplicate"}:
            status = "partial"
            break

    return {
        "status": status,
        "source": connector.source_name,
        "entity": connector.entity_name,
        "mode": "initial",
        "rolling": True,
        "window_start": window_start,
        "window_end": window_end,
        "max_window_days": max_window_days,
        "filters": effective_filters,
        "page_size": effective_page_size,
        "max_pages": max_pages,
        "batches_total": len(batches),
        "batches_executed": len(results),
        "batches": results,
        "object_uris": object_uris,
        "manifest_uris": manifest_uris,
        "pages_succeeded": pages_succeeded,
        "records_received": records_received,
    }
