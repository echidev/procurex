from __future__ import annotations

import argparse
import json
import logging
import re
import sys
import time
from typing import Any, cast

import requests

from procurex.config.loader import get_config
from procurex.connectors.base import RuntimeOptions
from procurex.connectors.usaspending import UsaSpendingConnector
from procurex.pipelines.ingest import (
    ExtractionMode,
    _build_canonical_request,
    _idempotency_key,
    run_extract,
    run_extract_rolling,
    split_window_into_batches,
)
from procurex.storage import s3 as s3_helper

UA = {"User-Agent": "PROCUREX/0.1.0 (portfolio project; contact via repo owner)", "Accept": "application/json"}

logger = logging.getLogger(__name__)

SUPPORTED_ENTITIES = {"transactions", "awards"}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="procurex ingest usaspending", description="Ingest USAspending records")
    parser.add_argument("--mode", choices=["initial", "incremental"], default=None)
    parser.add_argument("--entity", choices=sorted(SUPPORTED_ENTITIES), default="transactions")
    parser.add_argument("--window-start", default=None)
    parser.add_argument("--window-end", default=None)
    parser.add_argument("--watermark", default=None, help="Incremental watermark (ISO date)")
    parser.add_argument("--ncode", default=None, help="NAICS code filter (541512 default; empty disables if no --no-ncode)")
    parser.add_argument("--no-ncode", action="store_true", help="Do not apply NAICS filter")
    parser.add_argument("--page-size", type=int, default=None)
    parser.add_argument("--max-pages", type=int, default=None)
    parser.add_argument("--max-requests", type=int, default=None, help="Reserved; USAspending has no quota ledger (use --max-pages)")
    parser.add_argument("--daily-budget", type=int, default=None, help="Reserved; USAspending has no quota ledger (use --max-pages)")
    parser.add_argument("--request-delay", type=float, default=None, help="Seconds to wait between consecutive USAspending page requests.")
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--no-manifest", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--rolling", action="store_true", help="Split a broad initial window into batches <= max window days")
    parser.add_argument("--max-window-days", type=int, default=None)
    parser.add_argument("--bulk-mode", choices=["status", "download"], default=None,
                        help="Bulk download mode: check status only, or download zip after completion.")
    parser.add_argument("--bulk-wait-seconds", type=int, default=30,
                        help="Polling interval in seconds.")
    parser.add_argument("--bulk-max-wait", type=int, default=86400,
                        help="Max wait seconds for job completion (default 24h).")
    parser.add_argument("--bulk-resume", action="store_true",
                        help="Resume a previously submitted bulk job (use with --bulk-job-id).")
    parser.add_argument("--bulk-job-id", type=str, default=None,
                        help="Job ID to resume (requires --bulk-resume).")
    parser.add_argument("--backfill-missing-awards", action="store_true",
                        help="Backfill award observations missing from bronze by fetching award detail per generated_internal_id.")
    parser.add_argument("--award-ids-file", default=None,
                        help="Path to file with missing award IDs (CSV/JSONL/text; columns award_id,generated_internal_id or one ID per line).")
    parser.add_argument("--award-id-batch-size", type=int, default=50,
                        help="Awards per output JSON page during backfill.")
    parser.add_argument("--award-id-limit", type=int, default=None,
                        help="Max missing award IDs to process (for staged runs).")
    parser.add_argument("--catalog", default=None, help="Unity Catalog name for Databricks award backfill.")
    parser.add_argument("--databricks-host", default=None, help="Databricks workspace HTTPS host for award backfill.")
    parser.add_argument("--databricks-warehouse-id", default=None, help="Databricks SQL warehouse id for award backfill.")
    parser.add_argument("--databricks-profile", default=None, help="Databricks CLI profile used to obtain a token.")
    return parser


def _read_award_ids_file(path: str) -> list[dict[str, str]]:
    """Read missing award IDs from CSV/JSONL/text file.

    Accepted formats:
    - CSV with columns ``award_id`` and/or ``generated_internal_id``
    - JSONL objects with same keys
    - plain text, one generated_internal_id or award_id per line
    """
    import csv
    from pathlib import Path

    p = Path(path)
    text = p.read_text(encoding="utf-8")
    lines = [ln for ln in text.splitlines() if ln.strip()]
    if not lines:
        return []
    # JSONL
    if lines[0].lstrip().startswith("{"):
        out: list[dict[str, str]] = []
        for ln in lines:
            obj = json.loads(ln)
            if isinstance(obj, dict):
                gid = str(obj.get("generated_internal_id") or obj.get("award_id") or "").strip()
                aid = str(obj.get("award_id") or "").strip()
                if gid or aid:
                    out.append({"award_id": aid, "generated_internal_id": gid or aid})
        return out
    # CSV (header) or plain text
    if "," in lines[0] or "generated_internal_id" in lines[0].lower() or "award_id" in lines[0].lower():
        rows = list(csv.DictReader(lines))
        out = []
        for row in rows:
            gid = str(row.get("generated_internal_id") or row.get("award_id") or "").strip()
            aid = str(row.get("award_id") or "").strip()
            if gid or aid:
                out.append({"award_id": aid, "generated_internal_id": gid or aid})
        if out:
            return out
    # plain text
    return [{"award_id": ln.strip(), "generated_internal_id": ln.strip()} for ln in lines]


def _query_missing_award_ids_from_databricks(
    *,
    catalog: str,
    limit: int | None = None,
    host: str | None = None,
    warehouse_id: str | None = None,
    profile: str | None = None,
) -> list[dict[str, str]]:
    """Query missing award IDs from Databricks SQL using local CLI auth.

    Workspace details are supplied by the caller (CLI flags or configuration);
    nothing workspace-specific is embedded in source. Uses
    ``databricks auth token`` output from the selected local profile. No secret
    values are logged or returned.
    """
    import subprocess

    if not host or not warehouse_id:
        raise ValueError(
            "Databricks host and warehouse id are required for award backfill "
            "(set --databricks-host/--databricks-warehouse-id or config databricks.host/warehouse_id)"
        )
    if not host.startswith("https://"):
        raise ValueError("Databricks host must be an https:// URL")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
        raise ValueError("catalog must be a simple Unity Catalog identifier")
    auth_cmd = ["databricks", "auth", "token"]
    if profile:
        auth_cmd.extend(["--profile", profile])
    auth_cmd.extend(["-o", "json"])
    token_json = subprocess.check_output(auth_cmd, text=True)
    token = json.loads(token_json).get("access_token")
    if not token:
        raise ValueError("Databricks auth token unavailable")
    lim = f" LIMIT {int(limit)}" if limit else ""
    sql = (
        "SELECT DISTINCT tx.award_id, tx.generated_internal_id "
        f"FROM {catalog}.bronze.usaspending_transaction_observation tx "
        f"LEFT ANTI JOIN {catalog}.bronze.usaspending_award_observation ao ON tx.award_id = ao.award_id "
        "WHERE tx.award_id IS NOT NULL AND trim(tx.award_id) <> '' "
        "ORDER BY tx.award_id" + lim
    )
    url = f"{host}/api/2.0/sql/statements"
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    r = requests.post(url, headers=headers, json={"warehouse_id": warehouse_id, "statement": sql, "wait_timeout": "50s"}, timeout=60)
    r.raise_for_status()
    b = r.json()
    sid = b.get("statement_id")
    state = (b.get("status") or {}).get("state")
    deadline = time.time() + 300
    while state in ("PENDING", "RUNNING") and time.time() < deadline:
        time.sleep(5)
        rr = requests.get(f"{url}/{sid}", headers=headers, timeout=60)
        rr.raise_for_status()
        b = rr.json()
        state = (b.get("status") or {}).get("state")
    if state != "SUCCEEDED":
        raise ValueError(f"Databricks SQL state={state}")
    out: list[dict[str, str]] = []
    def _append_rows(body: dict[str, Any]) -> str | None:
        rows = ((body.get("result") or {}).get("data_array")) or []
        for row in rows:
            if not isinstance(row, list) or not row:
                continue
            aid = str(row[0]).strip() if row[0] is not None else ""
            gid = str(row[1]).strip() if len(row) > 1 and row[1] is not None else ""
            if aid or gid:
                out.append({"award_id": aid, "generated_internal_id": gid or aid})
        return ((body.get("result") or {}).get("next_chunk_internal_link"))
    next_link = _append_rows(b)
    while next_link:
        rr = requests.get(f"{host}{next_link}", headers=headers, timeout=60)
        rr.raise_for_status()
        b = rr.json()
        next_link = _append_rows(b)
    return out


def _backfill_missing_awards(args: argparse.Namespace, *, cfg) -> dict[str, Any]:
    """Fetch award detail pages for missing award IDs and write raw JSON pages."""
    import uuid
    from datetime import UTC, datetime

    from procurex.storage import manifests as manifest_store
    from procurex.storage import s3 as s3_helper

    entity = "awards"
    source = "usaspending"
    award_ids_file = args.award_ids_file
    limit = args.award_id_limit
    batch_size = max(1, int(args.award_id_batch_size or 50))
    run_id = args.run_id or f"award-gap-backfill-{uuid.uuid4().hex[:12]}"
    ingest_date = datetime.now(UTC).date().isoformat()

    if award_ids_file:
        missing = _read_award_ids_file(award_ids_file)
    else:
        missing = _query_missing_award_ids_from_databricks(
            catalog=getattr(args, "catalog", None) or cfg.get_databricks_catalog(),
            limit=limit,
            host=getattr(args, "databricks_host", None) or cfg.get_databricks_host(),
            warehouse_id=getattr(args, "databricks_warehouse_id", None) or cfg.get_databricks_warehouse_id(),
            profile=getattr(args, "databricks_profile", None) or cfg.get_databricks_profile(),
        )
    if limit is not None:
        missing = missing[: int(limit)]

    if args.dry_run:
        sample = [m.get("generated_internal_id") or m.get("award_id") for m in missing[:5]]
        return {
            "status": "dry_run",
            "source": source,
            "entity": entity,
            "mode": "backfill_missing_awards",
            "run_id": run_id,
            "ingest_date": ingest_date,
            "missing_count": len(missing),
            "batch_size": batch_size,
            "planned_pages": (len(missing) + batch_size - 1) // batch_size if missing else 0,
            "sample_ids": sample,
        }

    connector = UsaSpendingConnector(
        entity=entity,
        runtime=RuntimeOptions(request_delay=cfg.get_usaspending_request_delay_seconds()),
    )
    pages_written = 0
    records_ok = 0
    records_failed = 0
    object_uris: list[str] = []
    errors: list[dict[str, str]] = []
    page_entries: list[dict[str, Any]] = []

    def flush_rows(page_index: int, rows: list[dict[str, Any]], endpoint: str) -> None:
        nonlocal pages_written, object_uris
        if not rows:
            return
        payload = {
            "results": rows,
            "page_metadata": {"page": page_index, "hasNext": False, "count": len(rows)},
            "source_endpoint": endpoint,
        }
        body = s3_helper.dumps_json(payload)
        sha256 = s3_helper.sha256_bytes(body)
        key = f"raw/source={source}/entity={entity}/ingest_date={ingest_date}/run_id={run_id}/page={page_index}.json"
        uri = s3_helper.upload_json(key, payload)
        object_uris.append(uri)
        pages_written += 1
        page_entries.append({
            "page": page_index,
            "object_uri": uri,
            "object_key": key,
            "sha256": sha256,
            "byte_size": len(body),
            "record_count": len(rows),
            "request_context": {"mode": "backfill_missing_awards", "endpoint": endpoint},
            "uploaded_at": datetime.now(UTC).isoformat(),
        })

    # Prefer batched spending_by_award search (100 IDs/request). Fallback to per-award detail.
    request_delay = float(args.request_delay if args.request_delay is not None else (cfg.get_usaspending_request_delay_seconds() or 0))
    batch_size = max(1, min(int(batch_size), 100))
    page_index = 1
    for start in range(0, len(missing), batch_size):
        chunk = missing[start:start + batch_size]
        raw_ids = [str(item.get("award_id") or "").strip() for item in chunk]
        raw_ids = [r for r in raw_ids if r]
        fetched: list[dict[str, Any]] = []
        try:
            resp = connector.search_awards_by_ids(raw_ids, page_size=batch_size)
            results = resp.get("results")
            fetched = [row for row in results if isinstance(row, dict)] if isinstance(results, list) else []
        except Exception as exc:
            errors.append({"id": ",".join(raw_ids[:3]), "error": f"batch_search_failed:{str(exc)[:250]}"})
            fetched = []

        # Index by generated_internal_id and by Award ID for matching
        by_gid: dict[str, dict[str, Any]] = {}
        by_aid: dict[str, dict[str, Any]] = {}
        for row in fetched:
            if not isinstance(row, dict):
                continue
            gid = str(row.get("generated_internal_id") or "").strip()
            aid = str(row.get("Award ID") or row.get("award_id") or "").strip()
            if gid:
                by_gid[gid] = row
            if aid:
                by_aid[aid] = row

        rows_out: list[dict[str, Any]] = []
        missing_in_batch: list[dict[str, str]] = []
        for item in chunk:
            gid = str(item.get("generated_internal_id") or "").strip()
            aid = str(item.get("award_id") or "").strip()
            matched_row: dict[str, Any] | None = by_gid.get(gid) or by_aid.get(aid)
            if matched_row is not None:
                rows_out.append(matched_row)
                records_ok += 1
            else:
                missing_in_batch.append({"award_id": aid, "generated_internal_id": gid})

        # Fallback: detail endpoint per missing ID in this batch
        for item in missing_in_batch:
            gid = str(item.get("generated_internal_id") or item.get("award_id") or "").strip()
            if not gid:
                continue
            try:
                row = connector.fetch_award_detail(gid)
                rows_out.append(row)
                records_ok += 1
            except Exception as exc:
                records_failed += 1
                errors.append({"id": gid, "error": str(exc)[:300]})
            if request_delay > 0:
                time.sleep(request_delay)

        if rows_out:
            flush_rows(page_index, rows_out, "award_search_backfill")
            page_index += 1
        if request_delay > 0 and (start + batch_size) < len(missing):
            time.sleep(request_delay)

    manifest = {
        "run_id": run_id,
        "source": source,
        "entity": entity,
        "mode": "backfill_missing_awards",
        "status": "completed" if records_failed == 0 else "completed_with_errors",
        "ingest_date": ingest_date,
        "records_requested": len(missing),
        "records_ok": records_ok,
        "records_failed": records_failed,
        "pages_written": pages_written,
        "object_uris": object_uris,
        "pages": page_entries,
        "pages_requested": len(page_entries),
        "pages_succeeded": len(page_entries),
        "records_received": records_ok + records_failed,
        "objects_written": pages_written,
        "errors": errors[:50],
    }
    try:
        manifest_store.write_manifest(source, entity, ingest_date, run_id, manifest)
    except Exception:
        logger.exception("manifest write failed for backfill run_id=%s", run_id)
        manifest["manifest_write_error"] = "manifest_write_failed"
        raise
    return manifest


def run_from_args(args: argparse.Namespace) -> dict[str, Any]:
    cfg = get_config()
    if getattr(args, "backfill_missing_awards", False):
        return _backfill_missing_awards(args, cfg=cfg)
    mode = cast(ExtractionMode, args.mode or cfg.get_ingest_mode())
    entity = args.entity
    window_start = args.window_start or cfg.get_usaspending_window_start()
    window_end = args.window_end or cfg.get_usaspending_window_end()
    watermark = args.watermark

    if mode == "incremental" and not watermark and args.resume:
        try:
            from procurex.storage import checkpoints as checkpoint_store

            cp = checkpoint_store.load_checkpoint("usaspending", entity)
            if isinstance(cp, dict):
                watermark = cp.get("watermark") or cp.get("window_end") or cp.get("effective_window_end")
        except Exception:
            logger.debug("Could not resolve watermark from checkpoint", exc_info=True)

    if args.no_ncode:
        ncode: str | None = None
    elif args.ncode is not None:
        ncode = args.ncode if str(args.ncode).strip() != "" else None
    else:
        ncode = cfg.get_sam_naics() or "541512"

    filters = dict(cfg.get_ingest_filters())
    # NAICS filters must not inherit SAM filters under another key unless explicitly set.
    filters.pop("ncode", None)
    if ncode:
        filters["ncode"] = ncode
    else:
        filters.pop("ncode", None)

    page_size = args.page_size or cfg.get_usaspending_page_size()
    max_pages = args.max_pages or cfg.get_usaspending_max_pages()
    max_window_days = int(args.max_window_days) if args.max_window_days is not None else cfg.get_usaspending_max_window_days()
    if args.max_requests is not None or args.daily_budget is not None:
        raise ValueError(
            "USAspending request quota flags are not supported; "
            "use a bounded --max-pages window or the SAM budget controls instead."
        )
    request_delay = args.request_delay if args.request_delay is not None else cfg.get_usaspending_request_delay_seconds()
    force = bool(args.force)
    write_manifest = not bool(args.no_manifest)
    rolling = bool(getattr(args, "rolling", False))

    if rolling and mode != "initial":
        raise ValueError("--rolling is supported for --mode initial only")

    # Warn if the requested window exceeds the recommended max_window_days;
    # the --rolling flag splits large windows into API-safe batches.
    if mode == "initial" and window_start and window_end:
        from procurex.core._util import parse_iso_date

        start = parse_iso_date(str(window_start))
        end = parse_iso_date(str(window_end))
        window_days = (end - start).days
        recommended = cfg.get_usaspending_max_window_days()
        if window_days > recommended:
            print(
                f"[WARN] window spans {window_days} days (>{recommended} days "
                f"recommended); --rolling will split it into safer batches.",
                file=sys.stderr,
                flush=True,
            )

    if args.dry_run:
        if mode == "initial" and (not window_start or not window_end):
            raise ValueError("window_start and window_end are required for initial mode")
        if mode == "incremental" and not watermark and not args.resume:
            raise ValueError("watermark is required for incremental mode")
        if mode == "initial" and window_start and window_end:
            batches = split_window_into_batches(str(window_start), str(window_end), max_window_days=max_window_days)
            if len(batches) > 1 and not rolling:
                raise ValueError(
                    f"USAspending window exceeds {max_window_days} days ({len(batches)} batches). Re-run with --rolling."
                )

        connector = UsaSpendingConnector(entity=entity)
        canonical_request = _build_canonical_request(
            connector=connector,
            mode=mode,
            window_start=window_start,
            window_end=window_end,
            watermark=watermark,
            filters=filters,
            page_size=page_size,
            max_pages=max_pages,
        )
        fingerprint = _idempotency_key(canonical_request)
        rolling_batches = None
        if rolling and mode == "initial":
            rolling_batches = split_window_into_batches(
                str(window_start), str(window_end), max_window_days=max_window_days
            )
        return {
            "status": "dry_run",
            "source": "usaspending",
            "entity": entity,
            "mode": mode,
            "rolling": rolling,
            "max_window_days": max_window_days,
            "batches": rolling_batches,
            "batch_count": len(rolling_batches) if rolling_batches else 1,
            "window_start": window_start,
            "window_end": window_end,
            "watermark": watermark,
            "filters": filters,
            "canonical_request": canonical_request,
            "fingerprint": fingerprint,
            "page_size": page_size,
            "max_pages": max_pages,
            "resume": bool(args.resume),
            "force": force,
            "write_manifest": write_manifest,
        }

    connector = UsaSpendingConnector(
        entity=entity,
        runtime=RuntimeOptions(
            request_delay=request_delay,
            max_pages=max_pages,
            max_window_days=max_window_days,
            circuit_breaker_5xx_limit=cfg.get_usaspending_circuit_breaker_5xx_limit(),
            circuit_breaker_cooldown_seconds=cfg.get_usaspending_circuit_breaker_cooldown_seconds(),
        ),
    )

    if args.bulk_mode:
        # Bulk download path (no API pagination; submits job, polls, downloads zip to S3)
        if mode != "initial" or not window_start or not window_end:
            raise ValueError("bulk download requires initial mode with --window-start and --window-end")
        date_type = str(filters.get("date_type") or cfg.get_usaspending_date_type() or "last_modified_date")
        payload = {
            "filters": {
                "award_type_codes": ["A", "B", "C", "D"],
                "naics_codes": [ncode] if ncode else [],
                "time_period": [{"start_date": window_start, "end_date": window_end, "date_type": date_type}],
            }
        }
        payload_json: Any = payload
        submit_r = requests.post(
            "https://api.usaspending.gov/api/v2/download/transactions/",
            headers=UA, json=payload_json, timeout=120,
        )
        if submit_r.status_code != 200:
            return {"status": "bulk_submit_failed", "http": submit_r.status_code, "body": submit_r.text[:500]}
        job = submit_r.json()
        status_url = job.get("status_url", "")
        file_url = job.get("file_url", "")
        file_name = job.get("file_name", "")
        if not status_url or not file_url:
            return {"status": "bulk_submit_missing_urls", "response": job}
        waited = 0
        final_status = None
        status_body = None
        while waited < args.bulk_max_wait:
            time.sleep(args.bulk_wait_seconds)
            waited += args.bulk_wait_seconds
            sr = requests.get(status_url, headers=UA, timeout=60)
            if sr.status_code != 200:
                continue
            status_body = sr.json()
            final_status = status_body.get("status", "")
            if final_status in ("finished", "failed", "error"):
                break
        if final_status != "finished":
            return {"status": "bulk_not_finished", "final_status": final_status, "status_url": status_url, "file_url": file_url, "file_name": file_name}
        # Download zip and upload to S3
        dl = requests.get(file_url, headers=UA, timeout=300)
        if dl.status_code != 200:
            return {"status": "bulk_download_failed", "http": dl.status_code, "file_url": file_url}
        s3_key = f"bulk/source=usaspending/entity={entity}/window_start={window_start}/window_end={window_end}/{file_name}"
        s3_helper.upload_zip(s3_key, dl.content)
        return {
            "status": "bulk_download_completed",
            "source": "usaspending",
            "entity": entity,
            "mode": mode,
            "window_start": window_start,
            "window_end": window_end,
            "file_name": file_name,
            "file_url": file_url,
            "s3_key": s3_key,
            "total_rows": status_body.get("total_rows") if isinstance(status_body, dict) else None,
            "total_size": status_body.get("total_size") if isinstance(status_body, dict) else None,
        }

    if rolling:
        if not window_start or not window_end:
            raise ValueError("window_start and window_end are required for rolling initial extraction")
        return run_extract_rolling(
            connector,
            window_start=str(window_start),
            window_end=str(window_end),
            max_window_days=max_window_days,
            filters=filters,
            page_size=page_size,
            max_pages=max_pages,
            force=force,
            write_manifest=write_manifest,
            run_id_prefix=args.run_id,
            resume=bool(args.resume),
        )

    return run_extract(
        connector,
        mode=mode,
        window_start=window_start,
        window_end=window_end,
        watermark=watermark,
        filters=filters,
        page_size=page_size,
        max_pages=max_pages,
        run_id=args.run_id,
        force=force,
        write_manifest=write_manifest,
        resume=bool(args.resume),
    )


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    result = run_from_args(args)
    print(json.dumps(result, indent=2, default=str))
    return 0
